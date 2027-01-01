# Ce qui reste à faire

État au 2026-12-30, lu sur `release-v1` (`263fc0b`). Ce document donne l'ordre des chantiers et ajoute ceux qui manquaient à [05-release-v1.md](05-release-v1.md), qui garde le détail des lots 0 à 5.

## Où on en est

Les phases P0 à P6 sont codées. La sécurité (S1 à S14) l'est aussi en grande partie. Rien n'a tourné sur un vrai cluster, et la v1 n'est pas publiée.

Trois constats ne figuraient dans aucun document :

1. `release-v1` n'existe que sur le Mac : ni poussée, ni passée en CI.
2. La conformité de 5 895 / 5 895 ne comptait que les tests qui passent sur DynamoDB Local. Sur les 7 907 autres, 4 930 échouaient chez nous. L'étape 2 (branche `service-conformance`) en laisse 195 en échec.
3. DynamoDB a une recherche vectorielle depuis le 5 août 2026. dynafdb ne l'a pas ; `CreateTable` acceptait `VectorIndexes` sans rien dire, il le refuse depuis l'étape 3.

## Étape 1 : mettre le code à l'abri

- [ ] Pousser `release-v1`. C'est le seul exemplaire des droits par clé, de TLS et du chiffrement des secrets.
- [ ] Fusionner la PR #1 (`review-pr` vers `main`, CI verte, sans conflit), puis ouvrir la PR de `release-v1`.
- [ ] Faire passer les jobs `chart` et `image` sur GitHub : ils n'y ont jamais tourné.
- [ ] Protéger `main` et les tags. Le dépôt est public, `main` est sans protection.
- [ ] Ranger les restes. Les 11 `*_review_test.go` non suivis de `main` existent dans `release-v1`, 7 à l'identique et 4 dans une autre version. Le worktree `review-fixes` a 143 fichiers non commités, dont `internal/partiql/depth_test.go`, absent ailleurs : le comparer à `nesting_test.go` avant de supprimer quoi que ce soit.

Sortie : `main` contient tout, CI verte.

## Étape 2 : répondre comme DynamoDB, pas comme DynamoDB Local

Faisable tout de suite, sans compte AWS ni cluster.

D13 dit que le vrai service tranche. Le code suivait pourtant Local. La suite ExtendDB contient des attentes mesurées sur le service : c'est sur elle qu'on s'aligne.

Point de départ (passage du 22/12, avant les corrections de la revue) :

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

Résultats du 30/12/2026 sur `service-conformance` (serveur frais `-auth signed`, `JOBS=8`) :

| Note | Avant l'étape | Maintenant |
|---|---:|---:|
| Service : tous les tests, moins les ignorés et les exclus | 8 869 passés, 4 936 en échec ou en erreur, sans exclusion | **13 551 / 13 746** (98,6 %), 76 exclus |
| Local : les tests qui passent sur DynamoDB Local | 5 895 / 5 895 | **5 894 / 5 895** |

Trois tests passaient avant et ne passent plus :

- `test_transaction_vector_index_refused` est ignoré : sa table demande `VectorIndexes`, que `CreateTable` refuse désormais (étape 3). C'est celui qui manque à la note Local. Accepté le 2027-01-01 : mieux vaut refuser un index qui ne servirait à rien.
- `test_base64_missing_padding` et `test_tag_lsi_gsi` (Alternator) attendent le contraire de ce que la suite ExtendDB a mesuré sur le service. Ils échouent aussi sur Local.

- [x] Refaire le passage.
- [x] Seconde note, « service », dans `conformance.py`, avec ses exclusions justifiées ligne à ligne (`test/conformance/excluded`). Les deux notes sont dans le README.
- [x] Corriger `docs/dev.md` : Local sert à aller vite, la suite mesurée tranche.
- [x] Ce qui change le comportement, puis les messages, par famille. Il reste 9 tests en échec dans `test_expected_operand_types`, 28 dans `test_request_nesting_depth`, 6 dans `test_empty_expression`, aucun dans `test_expression_semantics` et `test_binary_base64`.
- [x] `test/smoke.py` et `test/differential` : les écarts voulus sont écrits un par un. `smoke.py` : 31 étapes, aucun écart inattendu.
- [ ] `test/differential` : avec une graine jamais essayée (`DIFF_SEED=90210`, 6 000 opérations, 2027-01-01), 9 familles d'écarts restent sans règle. Aucune ne touche aux données et aucune ne montre un défaut de dynafdb : 5 portent sur la capacité annoncée (clé d'index vide facturée par Local, lecture de la table comptée alors que l'index suffit, suppression d'un item absent dans une transaction), 4 sur l'erreur citée quand une requête en contient deux, dont une mesurée sur le service par ExtendDB (type d'une clé d'index avant la condition). Écrire leurs règles, puis essayer d'autres graines.

Les 195 échecs restants :

- 44 demandent un contrôle des signatures. Avec `-auth sigv4` ils passent ; 5 autres tests échouent alors, parce qu'on ne lit pas plus de 64 Kio d'un corps non signé (S6).
- 41 sont marqués xfail strict pour un défaut d'ExtendDB : ils passent chez nous, ce que pytest compte en échec.
- 28 attendent le texte d'ExtendDB pour une faute de type, pas celui du service.
- 82 autres, pas tous relus un par un :
  - [ ] Une table reste `UPDATING` le temps d'un changement de capacité, de classe ou de stream, et refuse alors un autre changement de capacité ; chez nous elle est tout de suite `ACTIVE` (`test_update_table_status`, 11). `WarmThroughput` après un changement de capacité (4), limite des changements de classe (1).
  - [ ] « Invalid operator used in KeyConditionExpression » : on ajoute l'opérateur, comme Local ; la suite ExtendDB ne l'attend pas (8 tests, dans trois fichiers).
  - [ ] Pages de GetRecords coupées à 512 Kio (`test_streams_page_bytes`, 2).
  - [ ] Relire le reste, dont une partie suit les textes d'ExtendDB (`_is_real_dynamodb`).
- [ ] Suivre la note « service » en CI.
- [ ] La mesurer sur le vrai DynamoDB (étape 6) : la suite dit ce qu'ExtendDB a relevé, pas ce qu'on a vu nous-mêmes. 28 des 76 exclus portent « not verifiable here ».

Sortie : plus aucune requête acceptée ou refusée à tort sans explication, et une note « service » suivie en CI.

## Étape 3 : ne plus ignorer une demande en silence

Fait. `CreateTable`, `UpdateTable`, `ImportTable` et les restaurations vérifient ces membres comme le service, puis :

| Membre | Réponse |
|---|---|
| `ResourcePolicy` | Refusé (`ValidationException`, « not supported by dynafdb ») |
| `SSESpecification` avec `KMSMasterKeyId` | Refusé |
| `SSESpecification` sans clé cliente | Accepté, rendu dans `SSEDescription` ; dynafdb ne chiffre rien lui-même (D12) |
| `VectorIndexes`, `VectorIndexUpdates` | Refusés (R3) |
| `WarmThroughput` | Accepté, vérifié et rendu ; aucun effet sur la capacité |

- [x] `TestNoMemberIsDroppedSilently` (`internal/catalog`) échoue si un membre du modèle n'est ni lu, ni refusé, ni documenté comme ignoré.
- [ ] Hors d'un groupe de régions, les membres des tables globales restent ignorés (D15) : `ReplicaUpdates`, `MultiRegionConsistency`, `GlobalTableWitnessUpdates`, `DisassociationProtectionEnabled`, `GlobalTableSourceArn`, `GlobalTableSettingsReplicationMode`.

## Étape 4 : ne pas perdre de données (lot 2)

- [x] Sauvegarder le cluster entier : `fdb.backup` dans le chart (`FoundationDBBackup`, chiffré). Validé contre les schémas de l'opérateur ; reste à l'essayer sur un vrai cluster et vers un vrai S3 (étape 5).
- [x] Restaurer dans un cluster vide et comparer item par item : `test/restore`, en CI. Tables, index, stream, jetons, backup à la demande et PITR reviennent à une même écriture. 24 à 27 s d'écritures perdues, 23 à 29 s pour resservir, sur un petit cluster. Reste à mesurer sur un volume réel.
- [x] Le test a montré une étape absente des docs de FDB et de l'opérateur lues pour ce travail : avancer la version du cluster restauré, sinon les consommateurs de streams sautent des enregistrements sans erreur ([ops.md](ops.md)).
- [x] Alerte sur l'âge de la sauvegarde : `DynafdbFDBBackupStale`. Elle voit aussi la mort des agents, que `status json` cache.
- [ ] Figer un jeu de données v1, relu en CI par chaque version suivante.
- [x] Refaire les 10 000 historiques de linéarisabilité et le scénario de backup. Le scénario d'export vers un vrai S3 attend l'étape 5.
- [x] Relire une seconde fois le chemin d'écriture (2027-01-01, deux relecteurs). Sept défauts prouvés par des tests, corrigés :
  - Un commit à l'issue inconnue, puis une table supprimée avant la nouvelle tentative : un lot pouvait dire non appliquées des écritures qui l'étaient (les renvoyer effaçait des écritures plus récentes), un `DeleteTable` pouvait supprimer aussi la table recréée sous le même nom, un `CreateTable` pouvait faire revenir une table supprimée.
  - `BatchExecuteStatement` : une instruction à bout de tentatives faisait échouer tout le lot, que le SDK renvoyait ; les instructions déjà appliquées l'étaient deux fois.
  - PartiQL à bout de tentatives répondait 500 au lieu de 503 (introduit à l'étape 2).
  - Une entrée de GSI plus longue que la limite de FoundationDB bloquait la création de l'index ; l'item est maintenant refusé, ou sauté s'il existait avant.
  - Déplacement de table : jetons contenant un octet nul perdus.
- [x] Tests de charge des relecteurs gardés : `test/stress` en CI, TTL et backups avec `DYNAFDB_STRESS=1`.
- [ ] À plusieurs cellules (expérimental), une part d'un `BatchExecuteStatement` qui finit en 5xx fait encore échouer toute la requête (`internal/placement/multi.go`), après que les autres parts ont écrit.
- [ ] À mesurer : l'export incrémental d'une table très modifiée lit jusqu'à 10 000 anciennes images une par une dans une transaction de 5 s (`filesStep`, `internal/export`) ; il pourrait ne jamais finir. Vu à la lecture, pas reproduit.
- [ ] À borner : chaque stream ouvert depuis 24 h reste dans le descripteur de la table (100 Ko au plus) ; plusieurs centaines d'activations par jour pourraient le remplir. Vu à la lecture, pas reproduit.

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
