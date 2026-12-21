# Décisions

Fichier canonique. Une décision change ici d'abord, le plan suit.
Dernière mise à jour : 2026-12-21.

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

## Ouvertes

| # | Question | Par défaut en attendant |
|---|---|---|
| Q1 | Nom définitif du projet. | `dynafdb` (provisoire, renommable). |
| Q2 | Encodage binaire des items : format maison ou CBOR ? | Format maison versionné (octet de version en tête). |
| Q3 | Nombre de shards de stream par défaut et règle de split auto. | 4 par table, doublement au-delà d'un débit mesuré. |
| Q4 | Backup par table : `fdbrestore` sur plage de clés avec réécriture de préfixe, ou bulk dump/load 8.0 ? | À trancher en P5 après test. Les flags exacts de `fdbrestore` (`--add-prefix` vs `--add_prefix`, combinaison avec `-k`) ne sont pas confirmés. |
| Q5 | Une `libfdb_c` 8.0 accepte-t-elle l'API 740 sans souci ? | À vérifier en P0. |
| Q6 | Licence de la suite `test/alternator` de ScyllaDB. | Vérifié : sur `master`, la suite est sous « ScyllaDB Source-Available License 1.1 », limitée à l'évaluation et l'amélioration de ScyllaDB. Le dernier tag AGPL est `scylla-6.2.3`. En attendant ta décision, `test/conformance/run.sh` clone ce tag dans `tmp/` et le lance sans rien copier dans le dépôt. |
| Q7 | Licence du projet. | — |
