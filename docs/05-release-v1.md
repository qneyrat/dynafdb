# Plan de la v1 en production

État au 2026-12-23. Branche `release-v1`, partie de `ci` (`e1a64ca`). Les décisions restent dans [00-decisions.md](00-decisions.md).

Repères : **[bloquant]** empêche le tag v1.0.0, **[après]** peut suivre en v1.x. Le code cité a été lu dans la PR #1 (`review-pr`), qui sera la base de la v1.

## 1. Périmètre proposé

La v1 couvre **une région, une cellule, un cluster FDB 7.4** : items, Query/Scan, Batch, transactions, LSI/GSI, Streams, TTL, throttling, PartiQL, backups, PITR, export et import S3.

Restent **expérimentaux**, éteints par défaut et annoncés comme tels au démarrage : `-cells` et la migration de tables, MREC (`-peer-regions`), MRSC (`-mrsc-cell`). Ils n'ont tourné que sur un Mac, en boucle locale. La rebascule MRSC est restée bloquée 3 fois sur 10 en labo, sans cause trouvée. FDB 8.0 attend aussi.

Ce choix retire de la v1 presque tous les « manques connus de P6 » du README.

## 2. À décider avant de commencer

| # | Question | Proposition |
|---|---|---|
| V1 | Le périmètre ci-dessus convient-il ? | **Décidé le 23/12/2026 : oui** (D23). |
| V2 | Où tourne la prod ? | **Kubernetes** (décidé). Reste à choisir le cluster : dédié de préférence, trois nœuds au moins, chacun dans sa zone si on veut survivre à la perte d'une zone. |
| V3 | Qui utilise le service : une équipe de confiance, ou plusieurs clients qui ne doivent pas voir les tables des autres ? | Droits minimaux par clé dans tous les cas (S1). |
| V4 | Un compte AWS de test pour la conformité contre le vrai DynamoDB ? | Oui, avec un budget plafonné. C'est l'arbitre (D13). |
| V5 | Quelles cibles : disponibilité, p99, débit, RPO et RTO ? | À chiffrer. Sans elles, les tests de charge et de reprise n'ont pas de critère de réussite. |
| V6 | Nom définitif (Q1) | **Décidé : `dynafdb`.** |
| V7 | D1, D5, D14, D20, D21 | À confirmer. D15 à D19 et D22 peuvent attendre si V1 est accepté. |

## 3. Lot 0 : une base saine [bloquant]

- [ ] Fusionner la PR #1 sur GitHub. Ses conflits avec `main` sont résolus et sa CI est verte ; elle est déjà fusionnée, en local, dans `release-v1`.
- [ ] Fusionner `ci` dans `main` et retirer la branche `ci` du déclencheur. Le premier passage est vert (gofmt, vet, `go test -race`).
- [ ] Ouvrir la PR de `release-v1` vers ce `main`.
- [x] Conformité à une cellule refaite le 23/12/2026 sur `release-v1` (Go 1.26.12) : 5 895 / 5 895, aucune 5xx ; `smoke.py` : 31 étapes, aucun écart inattendu.
- [ ] Refaire les scénarios de backup et d'export de bout en bout.
- [ ] Refaire 10 000 histoires de linéarisabilité après la résolution des conflits.

Sortie : `main` vert, conformité à une cellule au niveau de référence.

## 4. Lot 1 : sécurité

### Ce qui tient déjà

Signature SigV4 comparée à temps constant, dates à ±15 min, `X-Amz-Target` obligatoirement signé, corps toujours haché. Corps limités à 16 Mio, panics rattrapés, délais HTTP (PR #1). Image sans root ni shell de connexion, système de fichiers en lecture seule, capabilities retirées. NetworkPolicy sur FDB. Paquets FDB vérifiés par sha256, actions GitHub épinglées par SHA. Secret scanning et push protection actifs sur le dépôt.

### Ce qui manque

| # | Constat | Correction | |
|---|---|---|---|
| S1 | `-auth sigv4` authentifie sans autoriser : toute clé peut lire, supprimer ou exporter toutes les tables. Le champ `Rights` existe (`catalog/creds.go`), rien ne le lit. | Droits par clé : liste d'actions et motifs de tables. Contrôle sur **toutes** les tables d'une requête (Batch, transactions, PartiQL, index, streams, backups, exports), refus par défaut, `AccessDeniedException`. Un test parcourt toutes les opérations et échoue si l'une n'a pas de règle. | Fait (`internal/authz`), testé |
| S2 | Le binaire démarre avec `-auth none` par défaut et l'image ne passe pas `-auth` : un `docker run` nu est ouvert à tous. Le mode `signed` accepte n'importe quelle clé. | Défaut `sigv4`. `none` et `signed` refusés hors loopback sans un drapeau explicite du type `-insecure`. | Fait, testé |
| S3 | Pas de TLS sur l'API. SigV4 protège l'intégrité de la requête, pas la confidentialité des items ni l'intégrité des réponses. | Soit TLS natif (`-tls-cert`, `-tls-key`, rechargement à chaud), soit terminaison à l'Ingress, avec TLS jusqu'au pod si le réseau n'est pas de confiance. Exemple dans le chart, en gardant l'en-tête `Host` signé. | Fait : TLS natif, testé |
| S4 | FDB sans TLS dans le chart. Qui atteint le port 4501 avec le fichier cluster lit et écrit tout, clés d'accès comprises. | mTLS FDB : certificats, vérification des pairs, port 4500 seul ouvert, rotation testée. | Fait dans le chart, mTLS vérifié sur un FDB local ; **reste à jouer sur Kubernetes** (lot 3) |
| S5 | Les secrets des clés d'accès sont en clair dans FDB, donc aussi dans les sauvegardes du cluster. SigV4 exige de pouvoir retrouver le secret : le hacher est impossible. | Chiffrement enveloppe : clé maîtresse hors de FDB (Secret Kubernetes ou KMS), identifiant de clé stocké, commande de rotation. | Fait : clé maîtresse et rotation, testés |
| S6 | Le corps (16 Mio) est lu et sa syntaxe vérifiée **avant** la signature, sans plafond de requêtes simultanées. 256 connexions anonymes peuvent retenir 4 Gio, la limite mémoire d'un pod. | Refuser sur les en-têtes seuls quand c'est possible (signature absente, date, clé inconnue), budget global d'octets en vol, plafond de connexions. Attention à l'ordre des erreurs vérifié par la conformité. | Fait : refus sur les en-têtes, plafonds d'octets et de connexions, testés |
| S7 | Chaque clé d'accès inconnue déclenche une lecture FDB ; une clé de plusieurs Kio est cherchée et mise en cache telle quelle. | Valider la longueur et l'alphabet avant la recherche, borner le cache en octets, limiter le débit des échecs par IP. | Fait : format vérifié, une lecture partagée par seconde au plus ; pas de limite par IP |
| S8 | Export et import S3 utilisent les droits du **serveur** sur n'importe quel bucket nommé par le client. Une clé dynafdb donne donc accès à tous les buckets que voit le pod. | Liste de buckets et préfixes autorisés, vide par défaut (export et import coupés). Rôle S3 limité à ces buckets. | Fait, testé |
| S9 | Aucune trace d'audit : les requêtes sont journalisées en `debug`, donc rien en prod ne dit qui a supprimé une table. | Journal d'audit JSON : opérations de contrôle, refus d'accès, gestion des clés. Clé d'accès, table, adresse, identifiant de requête. Jamais de valeurs d'items. | Fait (`internal/audit`), sauf les commandes `dynafdbctl` (audit de Kubernetes) |
| S10 | Le chart ouvre le port d'admin (métriques, pprof) à tout le cluster, sans authentification ; la NetworkPolicy des pods dynafdb est éteinte par défaut. | pprof derrière un drapeau, éteint par défaut. NetworkPolicy active dans `values-prod.yaml`. Egress limité à FDB, DNS, S3 et OTLP. | Fait |
| S11 | Pas de chiffrement au repos (D12 : le disque s'en charge), mais rien ne le vérifie. | `StorageClass` chiffrée exigée et documentée, buckets de sauvegarde et d'export chiffrés. | Documenté ; **à vérifier sur la classe de stockage choisie** |
| S12 | Ni scan de vulnérabilités, ni SBOM, ni signature d'image. `govulncheck` échoue sur le Mac (en-têtes FDB absents) : **aucun résultat à ce jour**. | En CI : `govulncheck`, scan de l'image, SBOM, provenance et signature. Images de base épinglées par digest, version corrective de Go fixée. Dependabot activé. | `govulncheck` : 17 failles atteignables, 0 après Go 1.26.12. Scan, SBOM, signature écrits dans les workflows, **jamais exécutés sur GitHub** |
| S13 | `main` n'est pas protégée, pas de `SECURITY.md`. | Protection avec CI obligatoire, signalement privé des failles, tags protégés. | `SECURITY.md` écrit ; **protections GitHub à activer** |
| S14 | La révocation d'une clé met jusqu'à 10 s, la rotation n'est pas décrite. | Runbook : deux clés actives, bascule, révocation, clé compromise. | Runbooks écrits, **à dérouler** |
| S15 | L'API entre régions lit 16 Mio avant de vérifier le HMAC, un seul secret pour le groupe, `mrec-apply` ne vérifie pas que l'appelant est un réplica. | Avec la sortie d'expérimental de MREC et MRSC. | [après] |

### À vérifier

- [ ] Fuzzing prolongé des entrées non fiables : JSON, expressions, PartiQL, en-tête Authorization, jetons de pagination et itérateurs de stream, manifestes et fichiers d'import S3 (dont les bombes gzip).
- [ ] Un jeton de pagination ou un itérateur modifié, ou venu d'une autre table, ne donne accès à rien d'autre.
- [ ] Aucun secret ni valeur d'item dans les journaux, traces, messages d'erreur et profils.
- [ ] Coût maximal d'une seule requête (expression, filtre, transaction, parallel scan) borné en CPU et en mémoire.
- [ ] Test d'intrusion par une session séparée, sur le déploiement de préproduction, après S1 à S14.

Sortie : S1 à S14 fermés, chacun avec un test qui échoue sans la correction.

## 5. Lot 2 : ne pas perdre de données [bloquant]

- [ ] **Sauvegarde du cluster entier.** Les backups et le PITR de l'API vivent dans le même FDB : ils disparaissent avec lui. Déployer `FoundationDBBackup` vers un stockage objet extérieur au cluster.
- [ ] **Restauration réelle** dans un cluster vide : dynafdb redémarre dessus, comparaison item par item, GSI contrôlés (`index check`), streams et jobs repris. Mesurer RPO et RTO, les comparer à V5. À refaire à intervalle régulier.
- [ ] Alerte sur l'âge de la dernière sauvegarde restaurable (aucune aujourd'hui).
- [x] **Compatibilité des formats.** Version de cellule lue au démarrage (D27) : un binaire d'un autre format refuse de démarrer.
- [ ] Figer un jeu de données v1 et tester en CI que chaque version suivante le relit.
- [ ] Mise à jour progressive N vers N+1 puis retour arrière sous charge, anciens et nouveaux pods mêlés, avec le vérificateur de linéarisabilité.
- [ ] Double application après un 503 : décrite dans `ops.md`, à faire figurer dans les notes de version (utiliser `ClientRequestToken`).
- [ ] PITR au-delà de 1 Go, avec un gros journal à rejouer : jamais mesuré.

## 6. Lot 3 : un vrai cluster [bloquant]

Rien n'a encore tourné sur Kubernetes : le chart n'est validé qu'hors ligne.

- [ ] Déployer une préproduction identique à la prod avec l'opérateur FDB. Vérifier à chaque commande le contexte Kubernetes : ceux de ce poste visent d'autres clusters.
- [ ] Choisir la redondance. `values-prod.yaml` prend `double` avec un domaine de panne par nœud : la perte d'une zone n'est pas couverte. Comparer à `three_data_hall`.
- [ ] Pannes sous charge et linéarisabilité : pod API, worker, processus storage et log, coordinateur, nœud, zone, partition réseau, horloge décalée, disque presque plein.
- [ ] Charge : courbe de 1 à N pods API, cluster FDB répliqué, client sur une autre machine. À confronter aux 20 000 lectures/s par processus et aux 500 écritures/s sur une clé chaude mesurées sur le Mac.
- [ ] HPA : la limite supposée d'un processus est le thread réseau FDB, à un cœur. Vérifier que le CPU déclenche bien l'ajout de pods avant cette limite.
- [ ] Endurance : 72 h de charge mixte avec TTL, streams (consommateur KCL), PITR et backfill de GSI. Mémoire, files de jobs et espace disque doivent rester stables. Le plus long essai à ce jour dure 30 min.
- [ ] Déclencher chaque alerte et dérouler chaque runbook au moins une fois.
- [ ] Mettre FDB à jour d'un correctif 7.4.x sous charge.

## 7. Lot 4 : compatibilité DynamoDB [bloquant]

- [ ] Passer les suites contre le vrai DynamoDB (V4), classer chaque écart : corrigé, ou documenté.
- [ ] Tester les SDK réellement utilisés : Go et Python le sont, JavaScript et Java ne le sont pas (KCL mis à part).
- [ ] Publier la liste des écarts : clé chaude, pas de STS ni d'IAM, URL présignées absentes, jetons de session non interprétés, fonctions expérimentales.

## 8. Lot 5 : fabriquer la release [bloquant]

- [x] `-version` et `dynafdb_build_info` (version, commit, format).
- [ ] (écrit, jamais exécuté) Workflow déclenché par un tag : tests, image amd64 et arm64, SBOM, signature, publication de l'image et du chart, notes de version.
- [ ] CI : `helm lint`, `kubeconform`, construction et scan de l'image écrits, à voir tourner sur GitHub. Manque un test de fumée boto3. Conformité et linéarisabilité longue chaque nuit.
- [ ] Chart : version prise du tag (fait) ; restent l'image par digest et `values.schema.json`.
- [ ] `CHANGELOG.md` et politique de versions écrits ; reste le README, à réécrire autour de l'usage.
- [ ] Remplacer les chiffres non reproductibles des docs, ou les retirer.

## 9. Ordre et passage en prod

1. Décisions V1 à V7, puis lot 0.
2. Lots 1, 2 (formats) et 5 en parallèle ; la préproduction du lot 3 dès que l'image existe.
3. `v1.0.0-rc.1` : gel des fonctions, corrections seulement.
4. Sur la rc : conformité AWS, pannes, restauration, 72 h d'endurance, test d'intrusion. Une correction dans le chemin d'écriture relance linéarisabilité et endurance.
5. `v1.0.0`, puis montée progressive : une table non critique, copie du trafic si une source DynamoDB existe, comparaison, puis les autres tables. Garder un chemin de retour testé tant que la comparaison n'est pas nulle.

### Go / no-go

- [ ] Aucun constat critique ou majeur ouvert, S1 à S14 fermés.
- [ ] 0 écriture acquittée perdue dans tous les scénarios de panne.
- [ ] Restauration complète réussie, RPO et RTO tenus.
- [ ] 72 h sans dérive ni 5xx inexpliquée.
- [ ] Écarts avec le vrai DynamoDB tous corrigés ou publiés.
- [ ] Retour arrière de version réussi sous charge.
- [ ] Alertes reçues par quelqu'un, runbooks déroulés.

## 10. Risques principaux

1. **Un code écrit très vite.** Environ 100 000 lignes en deux jours ; la première revue a trouvé des pertes d'écritures malgré des tests verts. Prévoir une seconde revue du chemin d'écriture après le lot 0.
2. **Aucune mesure hors d'un Mac.** Le lot 3 peut remettre en cause le dimensionnement, voire des choix de conception.
3. **S1 touche toutes les opérations.** Une table oubliée dans une requête multi-tables est une faille : d'où le test exhaustif.
