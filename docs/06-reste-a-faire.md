# Ce qui reste à faire

État au 2026-12-30, lu sur `release-v1` (`263fc0b`). Ce document donne l'ordre des chantiers et ajoute ceux qui manquaient à [05-release-v1.md](05-release-v1.md), qui garde le détail des lots 0 à 5.

## Où on en est

Les phases P0 à P6 sont codées. La sécurité (S1 à S14) l'est aussi en grande partie. Rien n'a tourné sur un vrai cluster, et la v1 n'est pas publiée.

Trois constats ne figuraient dans aucun document :

1. `release-v1` n'existe que sur le Mac : ni poussée, ni passée en CI.
2. La conformité de 5 895 / 5 895 ne compte que les tests qui passent sur DynamoDB Local. Sur les 7 907 autres, 4 930 échouent chez nous.
3. DynamoDB a une recherche vectorielle depuis le 5 août 2026. dynafdb ne l'a pas, et `CreateTable` accepte `VectorIndexes` sans rien dire.

## Étape 1 : mettre le code à l'abri

- [ ] Pousser `release-v1`. C'est le seul exemplaire des droits par clé, de TLS et du chiffrement des secrets.
- [ ] Fusionner la PR #1 (`review-pr` vers `main`, CI verte, sans conflit), puis ouvrir la PR de `release-v1`.
- [ ] Faire passer les jobs `chart` et `image` sur GitHub : ils n'y ont jamais tourné.
- [ ] Protéger `main` et les tags. Le dépôt est public, `main` est sans protection.
- [ ] Ranger les restes. Les 11 `*_review_test.go` non suivis de `main` existent dans `release-v1`, 7 à l'identique et 4 dans une autre version. Le worktree `review-fixes` a 143 fichiers non commités, dont `internal/partiql/depth_test.go`, absent ailleurs : le comparer à `nesting_test.go` avant de supprimer quoi que ce soit.

Sortie : `main` contient tout, CI verte.

## Étape 2 : répondre comme DynamoDB, pas comme DynamoDB Local

Faisable tout de suite, sans compte AWS ni cluster.

D13 dit que le vrai service tranche. `docs/dev.md` dit pourtant d'interroger Local et de copier son message, et le code suit Local. La suite ExtendDB contient des attentes mesurées sur le service : on peut déjà s'en servir.

Résultats gardés dans `tmp/conformance` (passage du 22/12, avant les corrections de la revue) :

| | Tests |
|---|---:|
| Passent sur Local et chez nous | 5 895 |
| Échouent sur Local, passent chez nous | 2 975 |
| Échouent sur Local et chez nous | **4 930** |

Premier tri des 4 930, fait sur le texte des erreurs :

- environ 4 090 : la réponse diffère (message, préfixe, ordre des validations, type d'erreur) ;
- au moins 259 : on accepte une requête que le service refuse (89 sur les tags, 25 sur la taille de TransactGetItems) ;
- environ 158 : l'appel échoue chez nous ; une partie seulement sont des requêtes que le service accepte ;
- 28 : le test ne démarre pas, faute de configuration ou de table ; 15 portent sur `SearchVectors`.

Une partie est hors périmètre ou propre à ExtendDB. Le nombre d'écarts réels n'est pas connu.

- [ ] Refaire le passage sur `release-v1`.
- [ ] Ajouter à `conformance.py` une seconde note, « service », avec une liste d'exclusions justifiées une par une. Publier les deux notes dans le README.
- [ ] Corriger `docs/dev.md` : Local sert à aller vite, la suite mesurée tranche.
- [ ] Traiter d'abord ce qui change le comportement : requêtes acceptées à tort, requêtes refusées à tort. Exemple : un `ClientRequestToken` rejoué avec un placeholder renommé répond `IdempotentParameterMismatchException`, alors que la suite attend un succès.
- [ ] Puis les messages, par famille : `test_expected_operand_types` (215), `test_request_nesting_depth` (212), `test_empty_expression` (198), `test_expression_semantics` (178), `test_binary_base64` (158). Une même cause en couvre souvent beaucoup.
- [ ] Adapter `test/smoke.py` et `test/differential`, qui comparent à Local.

Sortie : plus aucune requête acceptée ou refusée à tort sans explication, et une note « service » suivie en CI.

## Étape 3 : ne plus ignorer une demande en silence

Fait. `CreateTable`, `UpdateTable`, `ImportTable` et les restaurations vérifient ces membres comme le service, puis :

| Membre | Réponse |
|---|---|
| `ResourcePolicy` | Refusé (`ValidationException`, « not supported by dynafdb ») |
| `SSESpecification` avec `KMSMasterKeyId` | Refusé |
| `SSESpecification` sans clé cliente | Accepté, rendu dans `SSEDescription` ; dynafdb ne chiffre rien lui-même (D12) |
| `VectorIndexes`, `VectorIndexUpdates` | Refusés |
| `WarmThroughput` | Accepté, vérifié et rendu ; aucun effet sur la capacité |

- [x] `TestNoMemberIsDroppedSilently` (`internal/catalog`) échoue si un membre du modèle n'est ni lu, ni refusé, ni documenté comme ignoré.
- [ ] Hors d'un groupe de régions, les membres des tables globales restent ignorés (D15) : `ReplicaUpdates`, `MultiRegionConsistency`, `GlobalTableWitnessUpdates`, `DisassociationProtectionEnabled`, `GlobalTableSourceArn`, `GlobalTableSettingsReplicationMode`.

## Étape 4 : ne pas perdre de données (lot 2)

- [ ] Sauvegarder le cluster entier. Le chart ne contient aucun `FoundationDBBackup`, et les backups de l'API vivent dans le même FDB que les tables.
- [ ] Restaurer dans un cluster vide, comparer item par item, mesurer RPO et RTO.
- [ ] Ajouter une alerte sur l'âge de la dernière sauvegarde : aucune des 17 alertes ne la couvre.
- [ ] Figer un jeu de données v1, relu en CI par chaque version suivante.
- [ ] Refaire les 10 000 historiques de linéarisabilité et les scénarios de backup et d'export sur `release-v1`.
- [ ] Relire une seconde fois le chemin d'écriture : la première revue y a trouvé des écritures perdues malgré des tests verts.

## Étape 5 : un vrai cluster (lot 3)

Demande un cluster Kubernetes dédié, donc une décision (V2).

- [ ] Déployer la préproduction avec l'opérateur et le mTLS FDB.
- [ ] Pannes sous charge, 72 h d'endurance, montée de version puis retour arrière.
- [ ] Courbe de charge de 1 à N pods.
- [ ] Déclencher chaque alerte, dérouler chaque runbook.

Trois pistes de performance attendent ces mesures : le plafond de 20 000 lectures/s par processus, les deux transactions FDB par requête (`TableForRequest`, puis l'opération), et la clé chaude à environ 500 écritures/s, qu'on pourrait améliorer en regroupant les écritures.

## Étape 6 : publier (lots 4 et 5)

- [ ] Passer la suite sur le vrai DynamoDB (V4). L'étape 2 réduit ce qu'il restera à corriger.
- [ ] Tester les SDK JavaScript et Java.
- [ ] Réécrire le README autour de l'usage, publier la liste des écarts.
- [ ] `v1.0.0-rc.1`, test d'intrusion, puis `v1.0.0`.

## Après la v1

- **Recherche vectorielle.** `SearchVectors` et les index vectoriels. ExtendDB fait un parcours exact par partition, un bon premier modèle. La suite a déjà des tests, exclus aujourd'hui.
- **Opérations en masse.** `StartBulkPutItems`, `DescribeBulkOperation`, `ListBulkOperations` et `CancelBulkOperation` sont dans le modèle du SDK Go, pas dans dynafdb. À étudier.
- **Cellules, MREC, MRSC.** À sortir d'expérimental après des essais sur un vrai réseau : rebascule MRSC bloquée 3 fois sur 10, pas d'anti-entropie MREC, conversion STRONG d'une table non vide, réglages non synchronisés, global tables avec `-cells`.
- **FDB 8.0.** GitHub marque encore la 8.0.1 « pre-release ». La 7.4.8 reste la dernière 7.4 qui ne l'est pas.
- **Hors périmètre jusqu'ici.** Kinesis, Contributor Insights, resource policies, `FilterSpecification` à l'export.

## Ce que tu dois décider

| # | Question | Proposition |
|---|---|---|
| R1 | Suit-on le vrai service quand il contredit Local ? | Oui, c'est déjà D13. |
| R2 | Refuser les membres non gérés (étape 3) ? | Oui. |
| R3 | La recherche vectorielle entre-t-elle dans la v1 ? | Non, en v1.1. |
| V2 | Quel cluster pour la préproduction ? | Dédié, trois nœuds au moins. |
| V3 | Une équipe de confiance, ou des clients à isoler ? | À trancher : le test d'intrusion en dépend. |
| V4 | Un compte AWS de test, budget plafonné ? | Oui. |
| V5 | Disponibilité, p99, débit, RPO, RTO ? | À chiffrer avant l'étape 5. |
| V7 | D1, D5, D14, D20, D21 | À confirmer. |

Les étapes 1 à 3 n'attendent que R1 et R2. L'étape 4 peut avancer en parallèle, sauf la restauration sur Kubernetes.
