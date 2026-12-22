# Décisions

Fichier canonique. Une décision change ici d'abord, le plan suit.
Dernière mise à jour : 2026-12-22.

## Prises

| # | Décision | Pourquoi |
|---|---|---|
| D1 | Moteur écrit par nous. Pas de fork de fdyno ni de backend pour ExtendDB. (Recommandation prise par défaut, à confirmer.) | Le moteur d'ExtendDB fige des choix qui ne passent pas à l'échelle (4 shards de stream, compteur de séquence par shard, TTL à 100 items/min, GSI asynchrones en file). fdyno est en pré-release et son repo `pratikgajjar/fdyno` est privé ou absent (`git ls-remote` : « Repository not found », 2026-12-21). |
| D2 | Go, bindings officiels `github.com/apple/foundationdb/bindings/go`. | Langage habituel. Au tag 8.0.1, les bindings déclarent `FDB_API_VERSION 800` ; le crate Rust 0.12.0 s'arrête à `fdb-7_4`. Le coût cgo (~1 µs) est négligeable face aux allers-retours FDB (~1 ms). |
| D3 | Dev sur FDB 7.4, cible 8.0 dès qu'un cluster de test tourne. | 8.0.1 est « Supported » dans le README mais marquée « Pre-release » sur GitHub, sans usage en prod documenté. |
| D4 | Compatibilité protocole : DynamoDB JSON 1.0 (`X-Amz-Target: DynamoDB_20120810.*`, `DynamoDBStreams_20120810.*`) + SigV4. Les SDK AWS marchent avec un simple endpoint override. | C'est la seule façon d'avoir « les mêmes features » côté client. |
| D5 | v1 : une table tient dans un seul cluster FDB. Les cellules multi-clusters et les global tables viennent en dernier (P6). (Recommandation prise par défaut, à confirmer.) | Un cluster FDB est testé jusqu'à ~500 processus et ~100 To. Découper une table sur plusieurs clusters ferait perdre les transactions. |
| D6 | GSI synchrones, écrits dans la transaction de l'item, sous forme de pointeurs. La projection est relue sur l'item de base au Query. | Les écritures d'index sont des set/clear aveugles : pas de conflit. Les pointeurs gardent la transaction petite même avec 20 GSI en `ALL`. Plus cohérent que DynamoDB, sans file de propagation. |
| D7 | Clé d'item `(T, 'i', h32(pk), pk, sk, chunk)`. | Le hash étale les clés de partition séquentielles sur les shards FDB et donne les segments du parallel scan sous forme de plages. |
| D8 | Streams sur des clés versionstampées (versionstamp tuple de 12 octets : 10 octets de commit + 2 octets d'index du record dans la transaction), sharding par `hash(pk) % N`, N évolue par générations. | Ordre exact par shard, aucun compteur chaud, lignage parent/enfant compatible KCL. Les 2 octets d'index évitent deux numéros de séquence identiques quand une transaction écrit plusieurs records. |
| D9 | Throttling RCU/WCU entièrement dans notre couche. | Le throttling FDB par quotas de tags est supprimé en 8.0. |
| D10 | Directory layer, pas de tenants FDB. | Tenants et metacluster sont supprimés en 8.0. |
| D11 | Idempotence : clé marqueur par requête non idempotente, qui contient aussi la réponse (ReturnValues), relue sur `commit_unknown_result`. `ClientRequestToken` gardé 10 min. | FDB peut renvoyer « résultat inconnu » ; un rejeu naïf applique un `ADD` deux fois (bug documenté chez fdyno). |
| D12 | Pas de chiffrement applicatif en v1 : chiffrement au niveau disque. | L'encryption at rest FDB est supprimée en 8.0. SSE/KMS par item reste une option plus tard. |
| D13 | Le vrai DynamoDB est l'arbitre de conformité. Des suites pytest d'ExtendDB (Apache-2.0), on ne garde que les tests qui passent avec `--real-dynamodb`. DynamoDB Local sert pour la CI rapide, pas pour trancher. | Tests boîte noire via boto3 : indépendants du langage. Le dossier `tests/` d'ExtendDB n'a pas encore été lu ; certains tests peuvent valider un comportement propre à ExtendDB. |
| D14 | Backups et PITR logiques, par table, dans dynafdb (piste b de Q4) : journal des changements versionstampé, toujours actif sur une table PITR et pendant un backup à la demande, image de base copiée par plages (floue), coupe à une version de commit. Pas de `fdbbackup`/`fdbrestore` pour ces opérations. (Décision prise par défaut, à confirmer par l'utilisateur.) Ne couvre que les backups de l'API DynamoDB, rangés dans le même cluster : la reprise après perte du cluster reste la sauvegarde du cluster entier par l'opérateur (`FoundationDBBackup`, [ops.md](ops.md), non testée avec dynafdb). | Mesuré le 21/12/2026, détails plus bas : `fdbrestore` verrouille toute la base pendant la restauration (erreur 1038 sur les autres écritures), alors que la piste b restaure une table vers une nouvelle table sans toucher aux autres, avec une cohérence exacte vérifiée item par item sous écritures concurrentes. Coût : sur une table PITR, chaque changement s'écrit deux fois et le débit d'écriture baisse de 8 à 16 % en médiane (bruit de 30 % entre passes). |

## Ouvertes

| # | Question | Par défaut en attendant |
|---|---|---|
| Q1 | Nom définitif du projet. | `dynafdb` (provisoire, renommable). |
| Q2 | Encodage binaire des items : format maison ou CBOR ? | Format maison versionné (octet de version en tête). |
| Q3 | Nombre de shards de stream par défaut et règle de split auto. | 4 par table, doublement au-delà d'un débit mesuré. |
| Q4 | Backup par table : `fdbrestore` sur plage de clés avec réécriture de préfixe, ou bulk dump/load 8.0 ? | Tranchée par défaut par D14 (à confirmer). Flags vérifiés sur 7.4.8 : `fdbrestore start -r URL -k "début fin" --remove-prefix P --add-prefix Q [-v VERSION]` ; la plage de destination doit être vide. |
| Q5 | Une `libfdb_c` 8.0 accepte-t-elle l'API 740 sans souci ? | À vérifier en P0. |
| Q6 | Licence de la suite `test/alternator` de ScyllaDB. | Vérifié : sur `master`, la suite est sous « ScyllaDB Source-Available License 1.1 », limitée à l'évaluation et l'amélioration de ScyllaDB. Le dernier tag AGPL est `scylla-6.2.3`. En attendant ta décision, `test/conformance/run.sh` clone ce tag dans `tmp/` et le lance sans rien copier dans le dépôt. |
| Q7 | Licence du projet. | — |

## Mesures pour Q4 (21/12/2026, conteneur de dev, FDB 7.4.8)

Piste a, `fdbbackup`/`backup_agent`/`fdbrestore` vers `file://`, sur un cluster jetable d'un processus lancé dans le conteneur (pas sur le cluster partagé : une restauration le verrouille). Script : `internal/backup/proto_fdbbackup_test.go`.

- Snapshot de 200 Mo (une plage de clés, `-k`) : restaurable 35 à 36 s après le démarrage de l'agent (deux essais). Ce délai compte aussi la prise en charge par l'agent : ce n'est pas un débit. Pas d'essai sur 1 Go.
- Restauration de 200 Mo avec réécriture de préfixe : 2,5 s ; à une version donnée (PITR, journal continu `-z`) de 270 Mo : 3,3 s. Les valeurs restaurées sont celles de la version demandée.
- Pendant la restauration, un écrivain sur une autre plage reçoit `1038 Database is locked` (45 refus sur 1 070 essais, toute la durée de la restauration) : `fdbrestore` verrouille la base entière. Toutes les tables de toutes les cellules du cluster deviennent indisponibles le temps de restaurer une seule table.
- Coût d'écriture : non mesuré. D'après la documentation FDB (non vérifié), chaque mutation de la plage est aussi écrite dans le journal système de backup puis envoyée par l'agent. Les débits relevés sur le cluster jetable (75 à 224 Mo/s avec la sauvegarde, 10 à 13 Mo/s sans, le cluster étant ralenti par son propre compactage) sont trop bruités pour conclure.
- Exploitation : un `backup_agent` par cluster à superviser, un conteneur de blobs, une sauvegarde par tag au niveau cluster. Le passage aux cellules (P6) lie le backup au cluster et aux préfixes de clés d'origine. Le comportement en 8.0 (outil, verrou) n'a pas été testé.

Piste b, implémentée (`internal/backup`), sur le cluster partagé (bruit des autres agents) :

- Cohérence : `TestPITRCutIsTransactional` restaure, sur l'horloge réelle, quatre instants pris pendant des virements TransactWriteItems entre comptes de shards différents : le total est conservé à chaque fois (coupe globale à une version, pas par shard). `TestBackupUnderConcurrentWrites` (1 700 à 2 100 écritures pendant la copie, pas de 5 items) et `TestPITRRestoreIsExact` (41 tours d'écritures pendant la copie de la base, pas de 1 item, restauration à 4 instants) comparent chaque item et le GSI au modèle : aucun écart. Ces tests échouent quand on désactive la phase d'annulation, le rejeu ou la compaction.
- Coût d'écriture (PutItem de 1 Ko, 32 clients, 60 000 opérations, trois passes, médiane) : sans journal 6 020 insertions/s et 6 450 réécritures/s ; avec PITR 5 050 et 5 960 (−16 % et −8 %) ; pendant un backup à la demande, avec images avant, 3 950 et 6 000. Les écarts entre passes atteignent 30 % : seul l'ordre de grandeur compte. En octets, un changement s'écrit deux fois (item puis enregistrement), trois fois pour une réécriture pendant un backup à la demande.
- 1 Go (256 000 items de 4 Ko, un GSI, 16 tâches de job) : backup à la demande 15,8 s (65 Mo/s) ; restauration vers une nouvelle table avec reconstruction du GSI 23,1 s (44 Mo/s) ; copie de la base PITR 18,2 s (56 Mo/s ; 43,6 s pendant une autre charge) ; calcul de la coupe 0,1 s ; restauration à un instant (copie de la base et rejeu de 10 % de réécritures) 38 à 45 s. La compaction ne replie que le journal sorti de la fenêtre : une restauration rejoue jusqu'à `RecoveryPeriodInDays` de journal (images complètes), son coût croît avec le volume écrit pendant la fenêtre, ce que ce chiffre ne montre pas. Sous cette charge, le cluster de dev sature : des pas de job dépassent 5 s et sont repris, sans échec.
- Exploitation : rien hors du processus dynafdb, les copies sont des jobs à bail (rôle worker). Les données restent dans FDB (répertoire `backups` de la cellule) derrière une interface `Store` qu'export et import réutiliseront vers S3.
- 8.0 : rien de spécifique à la version (versionstamps, `SetVersionstampedKey/Value`, plages).
- Cellules (P6) : backups et journal sont rangés par ID de table et par ID de backup, hors de l'espace de la table, et une image est une liste d'items indépendante des préfixes. Une table qui migre peut emporter ses backups (copie des images et du journal) ou les laisser lisibles dans l'ancienne cellule ; à trancher avec le service de placement.
