# Soak des streams avec un vrai consommateur KCL

Critère de sortie de P3 : un consommateur KCL tourne 24 h sous charge sans
trou ni doublon hors rejeu normal, et la purge suit le rythme. `soak.sh`
lance ce test ; la durée est un paramètre.

## Ce qui tourne

- Consommateur : `kcl/KclSoak.java`, Kinesis Client Library 1.14.9 avec le
  DynamoDB Streams Kinesis Adapter 1.6.1 (le consommateur que la doc AWS
  donne pour DynamoDB Streams), SDK AWS pour Java 1.12.710. Les jars viennent
  de Maven Central (`mvn dependency:copy-dependencies` sur `kcl/pom.xml`,
  mis en cache dans `KCL_LIB`) ; Java sur l'hôte (celui de DynamoDB Local
  suffit, 21 testé). Baux et points de reprise dans une table DynamoDB du
  même endpoint (`<table>_kcl`), point de reprise après chaque lot et à la
  fin de chaque shard (sinon KCL ne démarre pas les enfants), métriques
  CloudWatch coupées, départ `TRIM_HORIZON`. Une ligne par enregistrement
  dans `records.tsv`.
- Écrivain : `soak.py write`, 16 threads boto3, `UpdateItem ADD n :1` sur
  `KEYS` clés ; pour chaque clé les valeurs acquittées sont 1, 2, 3…, donc
  le stream doit les contenir chacune une fois, dans l'ordre. Le débit monte
  par paliers (`RATES`, chacun pendant `DURATION / len(RATES)`), ce qui fait
  splitter le stream pendant la lecture quand le serveur a un seuil bas.
- Vérification : `soak.py verify` compare `records.tsv` et `writes.tsv` :
  trous (écriture acquittée jamais lue), rejeux (même shard et même numéro de
  séquence lus deux fois : normal après une reprise), doublons (même
  changement sous deux numéros de séquence : un bug), désordre par clé,
  lignage des shards (`DescribeStream`) et shards lus. Code de sortie 1 sur
  un trou, un doublon ou un désordre.

## Lancer

```sh
scripts/dev-serve 8270 -cell p6gaps-soak -admin-listen 0.0.0.0:9270 \
  -stream-split-threshold 1200 -stream-retention 10m
DYNAFDB_URL=http://<ip>:8270 ADMIN_URL=http://<ip>:9270 DURATION=1800 test/streams/soak.sh
```

- `-stream-split-threshold 1200` (enregistrements par shard et par minute) :
  4 shards splittent à 100 écritures/s, 8 à 300, 16 à 600. Le seuil par
  défaut (60 000) ne splitterait pas à ces débits.
- `-stream-retention 10m` : la purge travaille pendant un test de 30 min ;
  avec 24 h (défaut), seul un test de plus de 24 h l'exerce.
- `scripts/dev-serve` lance avec `-throttle=off` : la table de baux de KCL
  est créée en mode provisionné (10/10) et serait throttlée par un serveur
  `-throttle=on`.
- Test de 24 h : `DURATION=86400` (et, pour exercer la purge de 24 h, garder
  la rétention par défaut). Rien n'a été lancé sur 24 h.
- Sorties dans `OUT` (défaut `tmp/streams-soak/<date>`) : `writes.tsv`,
  `records.tsv`, `kcl.out` (journal KCL, lignes `KCLSOAK`), `kcl-errors.txt`,
  `metrics.txt` (séries `dynafdb_stream*` et `dynafdb_job*` chaque minute,
  dont `dynafdb_stream_purge_backlog_seconds`), `report.json`.

## Résultats

Voir le paragraphe « État » de P3 dans `docs/01-plan.md`.
