# Développer sur dynafdb

## Environnement

- Go 1.25 sur l'hôte (macOS arm64). Les paquets purs (sans FoundationDB) se testent directement : `go test ./internal/number/...`.
- Les paquets qui parlent à FoundationDB utilisent cgo et `libfdb_c`. Ils tournent dans le conteneur de dev :
  - `scripts/dev-up` construit et démarre le conteneur `dynafdb-dev` avec Apple container (`container`, pas Docker) : FDB 7.4.8, 3 processus, base `single ssd` ;
  - `scripts/dgo test ./internal/engine/...` lance `go` dans le conteneur, dépôt monté sur `/src` ;
  - `container exec dynafdb-dev fdbcli --exec status` pour l'état du cluster. Le port 8000 du conteneur est publié sur l'hôte.
- Oracle de référence : DynamoDB Local tourne sur l'hôte, `http://localhost:8001` (hors dépôt, dans `~/Dev/perso/dynafdb-tools/ddblocal`). Le vrai DynamoDB tranche en cas de doute, mais on n'a pas d'identifiants AWS pour l'instant.
- Python pour les tests boîte noire : `~/Dev/perso/dynafdb-tools/.venv/bin/python` (boto3, pytest, requests). Identifiants factices : `AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x`, région `us-east-1`.
  Attention : DynamoDB Local exige des noms de table de 3 caractères minimum.

## Règles

- Les paquets purs n'importent jamais `github.com/apple/foundationdb/...`.
- `internal/types.AV` et `internal/number` sont le contrat partagé. Ne pas changer leurs signatures exportées sans mettre à jour tous les appelants.
- Les messages d'erreur renvoyés aux clients reprennent ceux de DynamoDB mot pour mot. En cas de doute, interroger DynamoDB Local et copier son message.
- Tout comportement observable se vérifie contre l'oracle avant d'être considéré fini.
- `gofmt` et `go vet` propres. Pas de dépendance externe sans raison écrite dans le commit.

## Lancer le serveur

- `scripts/dev-serve` compile `cmd/dynafdb` dans le conteneur et le lance en arrière-plan sur `0.0.0.0:8000` (cellule `dev`, sans authentification). Le port 8000 est publié : `http://localhost:8000`. Un autre port : `scripts/dev-serve 8010` (joignable sur l'IP du conteneur, `container ls`). Des options en plus : `scripts/dev-serve 8000 -auth sigv4 -cell autre`.
- `scripts/dev-serve stop [port]` l'arrête, `scripts/dev-serve logs [port]` suit le journal (`/tmp/dynafdb-<port>.log` dans le conteneur).
- Clés d'accès pour `-auth sigv4` : `container exec dynafdb-dev /tmp/dynafdbctl -cell dev keys create -name moi` après `scripts/dgo build -o /tmp/dynafdbctl ./cmd/dynafdbctl`. `dynafdbctl status` résume le cluster et les tables, `dynafdbctl jobs list` les jobs de fond.
- `test/smoke.py` rejoue le même scénario boto3 contre dynafdb (`:8000`) et DynamoDB Local (`:8001`) et compare les réponses hors champs volatils : `~/Dev/perso/dynafdb-tools/.venv/bin/python test/smoke.py`.
- `test/differential` : séquences aléatoires d'opérations (tables avec LSI, GSI, streams, TTL ; écritures conditionnelles, Query et Scan paginés, batchs, transactions, GetRecords) envoyées à DynamoDB Local et à un dynafdb lancé dans le test, réponses normalisées et comparées, divergences minimisées (ddmin). Dans le conteneur ; `scripts/dgo` ne transmet pas l'environnement, d'où `container exec -e` : `container exec -i -w /src -e DIFF_OPS=20000 -e DIFF_REPORT=/src/tmp/diff.json -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod dynafdb-dev go test -run TestDifferential -v -timeout 60m ./test/differential/`. Les écarts voulus sont listés dans `known.go`, le reste fait échouer le test. `TestLoadGSI` : 16 clients concurrents, puis exactitude des index au niveau des clés, du stream, d'ItemCount, et absence de fuite. Détails dans `test/differential/doc.go`.
- `test/conformance/run.sh` fait tourner les suites boto3 d'ExtendDB (Apache-2.0) et d'Alternator 6.2.3 (AGPL, exécutée depuis `tmp/` sans copie) contre Local puis dynafdb ; la référence est ce qui passe sur Local. Tableau par fichier dans `tmp/conformance/report.md`. Détails : `test/conformance/README.md`.

Options de `dynafdb` : `-listen`, `-cluster-file`, `-cell` (répertoire racine `["dynafdb", cell]`), `-region` et `-account` (ARN), `-endpoint` (DescribeEndpoints), `-auth none|sigv4`, `-roles api,worker`, `-worker-concurrency`, `-ttl-sweep-every` (période du balayage TTL, 1 min par défaut), `-log-level`. SIGINT ou SIGTERM : le serveur HTTP se vide (10 s au plus) et les workers finissent leur pas en cours.

## Moteur

```
cmd/dynafdb ── internal/server ── internal/protocol (HTTP, SigV4, erreurs)
                    │
                    ├── internal/catalog   descripteurs, cache, plan de contrôle, clés d'accès
                    ├── internal/engine    écriture et lecture d'items, hooks de mutation
                    └── internal/jobs      jobs de fond à bail (rôle worker)
                              │
                         internal/fdbx      ouverture, boucle de transaction, marqueurs D11, versionstamps
```

Les tests FDB tournent dans le conteneur (`scripts/dgo test -race ./internal/engine/...`). Chaque test ouvre sa base avec `fdbtest.Open(t)` : racine privée `["dynafdb-test", <test>-<nanotime>]`, effacée à la fin. Le cluster est partagé entre agents : ne jamais écrire ailleurs.

### fdbx

- `fdbx.Open` (API 740, fichier cluster, cellule) ; `DB.Dir("catalog")`, `DB.Dir("jobs")`, `DB.Dir("tables")`.
- `fdbx.Run(ctx, db, fn)` : transaction avec retry, timeout 5 s, limite 10 Mo. `fn` est rejouée à chaque tentative et ne doit rien faire hors de la transaction. `fdbx.Read` : lecture seule.
- `fdbx.RunIdempotent(ctx, db, Marker{Key, Encode, Decode}, fn)` : D11. Après `commit_unknown_result`, la tentative suivante relit le marqueur ; s'il existe, la réponse stockée est renvoyée sans rejouer. Les marqueurs d'items (`keys.MarkerKey`) sont effacés après 10 min par le job périodique `engine.marker-gc`.
- `\xff/metadataVersion` marche en 7.4.8 : modifiable seulement par `SetVersionstampedValue`, illisible après l'avoir modifiée dans la même transaction (1036), et une lecture non snapshot entre en conflit avec toute modification du cluster. On la lit en snapshot.
- Injection de fautes pour les tests : `db.SetFaults(&fdbx.Faults{})`, puis `UnknownNext(n)` (vrai commit puis `commit_unknown_result`) ou `ConflictNext(n)`.

### catalog

- Descripteurs JSON sous `('t', nom)` du répertoire `catalog`, préfixe de table alloué par le directory layer (`tables/<id>`), compteurs ItemCount/TableSizeBytes en ajouts atomiques sur 16 shards.
- `Catalog.Table(tr, nom)` : cache invalidé par la version de métadonnées puis par la version du catalogue de la cellule ; conflit de lecture sur le descripteur dans les transactions d'écriture.
- `Catalog.Mutate(ctx, nom, fn)` pour changer un descripteur (TTL, streams, statut d'index) ; `Table.SetExt(nom, v)` pour l'état propre d'un paquet.
- `Catalog.SetIndexHooks(IndexHooks{OnCreate, OnDelete})` : création et suppression de GSI en ligne (UpdateTable). Sans hook, un GSI créé reste `CREATING`.
- DeleteTable : `DELETING` + job `catalog.drop-table`, puis suppression immédiate (un ClearRange) ; le job finit le travail si le processus meurt entre les deux.

### engine : points d'extension

- Écriture en trois phases, réutilisables par TransactWriteItems dans une seule transaction FDB : `PreparePut/PrepareUpdate/PrepareDelete` (validation pure, sans FDB) → `Check(ctx, tx, op)` (lit l'item, évalue la condition, calcule le nouvel item ; un échec de condition est `Checked.Failed`, pas une erreur) → `Apply(ctx, tx, checked)` (écrit les morceaux, capacité, hooks, ReturnValues). `Write` enchaîne les deux dernières dans sa propre transaction, avec marqueur D11 si l'écriture n'est pas idempotente.
- Hook de mutation : `engine.AddHook(h)`, `h.OnMutation(ctx, *Mutation)` appelé dans la transaction de chaque écriture d'item avec la table, la clé, l'ancien et le nouvel item, la transaction (`m.Tx.Tr`), l'origine de la requête (`m.Tx.Origin` : opération, request ID, principal, `Service` pour le TTL), l'allocateur d'index de record de stream (`m.Tx.NextRecordIndex()`, versionstamp D8) et la capacité où compter les unités d'index (`m.Consumed`). Un hook peut aussi valider le nouvel item (`ItemValidator`, clés d'index).
- Lecture de plage : `engine.ScanItems(tr, table, RangeOptions{Begin, End, Reverse, Limit, MaxBytes, Snapshot}, fn)` réassemble les items en morceaux dans les deux sens et donne la plage de reprise ; `engine.ScanIndex(tr, table, index, RangeOptions, fn)` fait de même sur les entrées d'un LSI ou GSI et va chercher les items de base dans la même transaction (lectures parallèles) ; `engine.ReadItems` lit des items par clé en parallèle.
- `engine.PrepareProjection` (ProjectionExpression ou AttributesToGet) et `engine.ConsumedCapacity` servent à toutes les lectures.

### jobs

- `jobs.Registry.Register(kind, Handler{Step, OnComplete})`, `Queue.EnqueueTx(tr, kind, params, plages)`, `Runner{Queue, Registry}.Run(ctx)` dans le rôle worker. `Registry.Schedule(Schedule{Kind, Every})` pour un job périodique lancé une seule fois par cellule (purge, TTL) ; les jobs finis sont effacés après 24 h.
- Chaque pas est une transaction qui vérifie le bail (propriétaire, époque, expiration), exécute le travail et enregistre la progression : un pas s'applique au plus une fois, un worker mort est remplacé à l'expiration de son bail (10 s par défaut), un worker zombie ne peut plus rien valider.

### streams

- État d'un stream dans le descripteur (`Table.Ext["streams"]` : streams de la table, générations de shards) : l'écriture d'un item le lit avec le descripteur, sans lecture de plus, et entre en conflit avec un changement de génération. Bornes de séquence des générations, points de purge, compteurs de split et clé de signature des itérateurs dans le répertoire `streams` de la cellule.
- `catalog.SetStreamHooks` : CreateTable et UpdateTable ouvrent ou ferment une génération dans leur transaction. `streams.Service.Split(ctx, table)` double le nombre de shards (enfant j, parent j % N) ; le job `streams.purge` (chaque minute) le fait seul au-delà de `Config.SplitThreshold` enregistrements par shard et par minute, coupe à 24 h par shard (bissection puis un `ClearRange`) et oublie les générations et streams expirés.
- Réglages : `server.Config.Streams` (shards par génération, défaut 4 ; rétention ; durée des itérateurs ; seuil de split ; horloge).
- Écarts : DeleteTable efface les enregistrements du stream avec la table (DynamoDB Local les garde 24 h, DISABLED) ; `ApproximateCreationDateTime` arrondi à la minute comme Local ; les détails sont dans `internal/streams/doc.go`.

### server : où brancher les autres opérations

- Un fichier par fonctionnalité dans `internal/server`, qui appelle `RegisterFeature(Feature{Name, Order, Setup})` depuis `init` : `query.go` (OrderQuery), `batch.go` (OrderBatch), `transact.go` (OrderTransact), `indexes.go` (OrderIndexes), `ttl.go` (OrderTTL), `streams.go` (OrderStreams). `Setup` enregistre ses handlers (`s.Handle("Query", protocol.TypedPrecheck(...))`, `s.HandleStreams(...)`), ses hooks (`s.Engine.AddHook`, dans l'ordre des features), ses handlers de jobs (`s.Jobs.Register`).
- `unimplemented.go` répond `UnknownOperationException` « An unknown operation was requested. » (comme DynamoDB Local) à toute opération du modèle sans handler. Un nouveau handler prend la place sans modifier ce fichier.
- Authentification : `-auth sigv4` vérifie les signatures avec les clés du catalogue (`dynafdbctl keys create`), cache de 10 s ; `-auth none` pour le dev.

### Écarts connus avec DynamoDB Local

- Table absente : « Cannot do operations on a non-existent table » (DynamoDB Local) ; le vrai service dit « Requested resource not found ». Une seule constante : `catalog.MsgTableNotFound`.
- DeleteTable répond `DELETING` (vrai service), DynamoDB Local `ACTIVE`.
- DeleteItem d'un item absent : DynamoDB Local renvoie toujours ConsumedCapacity, même non demandé ; pas nous.
- Tags et DescribeEndpoints : absents de DynamoDB Local, implémentés d'après le modèle d'API (messages non vérifiés).
- Les détails par paquet sont dans les `doc.go` (catalog, engine, jobs, fdbx, server, streams).
