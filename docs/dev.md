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
- `test/smoke.py` rejoue le même scénario boto3 contre dynafdb (`:8000`) et DynamoDB Local (`:8001`) et compare les réponses hors champs volatils : `~/Dev/perso/dynafdb-tools/.venv/bin/python test/smoke.py` (`--dynafdb URL --oracle URL`, `--table-prefix` pour le nom de la table, `smoke-` par défaut).
- `test/differential` : séquences aléatoires d'opérations (tables avec LSI, GSI, streams, TTL ; écritures conditionnelles, Query et Scan paginés, batchs, transactions, GetRecords) envoyées à DynamoDB Local et à un dynafdb lancé dans le test, réponses normalisées et comparées, divergences minimisées (ddmin). Dans le conteneur ; `scripts/dgo` ne transmet pas l'environnement, d'où `container exec -e` : `container exec -i -w /src -e DIFF_OPS=20000 -e DIFF_REPORT=/src/tmp/diff.json -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod dynafdb-dev go test -run TestDifferential -v -timeout 60m ./test/differential/`. Les écarts voulus sont listés dans `known.go`, le reste fait échouer le test. `TestLoadGSI` : 16 clients concurrents, puis exactitude des index au niveau des clés, du stream, d'ItemCount, et absence de fuite. Détails dans `test/differential/doc.go`.
- `test/conformance/run.sh` fait tourner les suites boto3 d'ExtendDB (Apache-2.0) et d'Alternator 6.2.3 (AGPL, exécutée depuis `tmp/` sans copie) contre Local puis dynafdb ; la référence est ce qui passe sur Local. Tableau par fichier dans `tmp/conformance/report.md`. Détails : `test/conformance/README.md`.

Options de `dynafdb` : `-listen`, `-cluster-file`, `-cell` (répertoire racine `["dynafdb", cell]`), `-region` et `-account` (ARN), `-endpoint` (DescribeEndpoints), `-auth none|signed|sigv4`, `-roles api,worker`, `-worker-concurrency`, `-ttl-sweep-every` (période du balayage TTL, 1 min par défaut), `-fdb-retry-budget` (durée pendant laquelle une requête réessaie ses transactions FDB, 10 s par défaut, puis 503), `-throttle on|off` (throttling RCU/WCU, `on` par défaut ; `scripts/dev-serve` passe `off`), `-throttle-burst` (300 s), `-throttle-heartbeat` (1 s), `-log-level` ; backups et PITR (`-backup-*`) et S3 (`-s3-*`, `-export-min-incremental`) : sections « Backups et PITR » et « Export et import S3 » plus bas ; observabilité : « Exploitation ». `dynafdb -h` les liste toutes. SIGINT ou SIGTERM : le serveur HTTP se vide (10 s au plus) et les workers finissent leur pas en cours.

## Exploitation

- Déploiement, dimensionnement, mise à jour de FDB et runbooks : [ops.md](ops.md).
- Métriques, `/healthz`, `/readyz`, pprof, traces et alertes : [observability.md](observability.md). Options : `-admin-listen` (`:9100` ; port pris = erreur loguée, pas fatale ; plusieurs serveurs dans le conteneur : donner un port à chacun, ex. `scripts/dev-serve 8030 -cell c -admin-listen 0.0.0.0:9130`), `-metrics-max-tables`, `-metrics-cell-every`, `-otlp-endpoint`, `-otlp-sample-ratio`, `-log-format text|json`. `dynafdbctl status --json [--raw]`.
- `scripts/dev-cluster start -port P -cell C [-api N] [-workers M] [-lb]` : N API (`-roles api`) sur des ports consécutifs et M workers dans le conteneur, plus un répartiteur round-robin (`deploy/dev/lb`) sur P avec `-lb` ; affiche la liste des endpoints. `stop|status|logs -port P`. Tout vit dans `/tmp/dyncluster-P` du conteneur.
- Image de production : `container build -f deploy/Dockerfile -t dynafdb:dev .` (contexte limité par `.dockerignore`). Chart Helm : `deploy/k8s/dynafdb` (valeurs `values-dev.yaml`, `values-prod.yaml`), validé hors ligne par `deploy/k8s/validate.sh` (jamais de `kubectl` ni de contexte kube ici).
- `dynafdbctl` en plus de `keys`, `status`, `jobs list|delete` : `jobs show|retry|abort`, `index abort <table> <index>` (GSI bloqué en CREATING), `index check [-repair] <table> <index>` (index comparé à la table, code de sortie 3 si écart), `ttl reset [-disable] <table>` (TTL bloqué en ENABLING), `cells list`. Le code est dans `internal/jobs/admin.go`, `internal/index/admin.go`, `internal/ttl/admin.go`, `internal/catalog/admin.go`.

## Charge

- `cmd/dynafdb-bench` : générateur de charge (YCSB A à F, plus W pour PutItem et H pour les items chauds), `create|load|run|drop`, client aws-sdk-go-v2 (`-client sdk`) ou JSON direct (`-client raw`, `-auth none`), sans retry client, `-target` sans omission coordonnée, p50 à p99,9 par opération, erreurs par nom et statut, compteurs serveur lus sur `-admin` (CPU, conflits FDB, GC). Pur Go : il tourne sur l'hôte. Doc dans le commentaire du paquet.
- Campagne P4 : scripts `test/bench/*.sh` (résultats dans `$OUT`, par défaut `tmp/bench`), tableaux et figure par `go run ./test/bench/plot`. Méthode, chiffres et limites : [04-bench.md](04-bench.md). `scripts/dev-cluster ... -env "GOGC=200"` passe des variables d'environnement aux processus.
- À retenir : jamais `GOGC=off` avec `GOMEMLIMIT` (RSS 3,4 Go pour 0,6 Go de tas : la mémoire C du client FDB est libérée par les finaliseurs des bindings, donc après un GC) ; un processus API plafonne vers 20 000 lectures/s avec du CPU libre (suspect : le thread réseau du client FDB, non démontré).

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
- `fdbx.Run(ctx, db, fn)` : transaction avec retry, timeout 5 s par transaction, limite 10 Mo. `fn` est rejouée à chaque tentative et ne doit rien faire hors de la transaction. `fdbx.Read` : lecture seule.
- Retries : `OnError` (backoff FDB plafonné à 250 ms) dans la transaction ; quand elle atteint ses 5 s, une nouvelle transaction (backoff 20 ms → 1 s, jitter), jusqu'au budget : `fdbx.WithRetryDeadline` (posé par le serveur, un par requête) sinon `db.RetryBudget()` (10 s, `-fdb-retry-budget`). Budget épuisé : `*fdbx.RetryError`, que le serveur renvoie en 503 `ServiceUnavailable` (les SDK le réessaient ; BatchWriteItem met les requêtes concernées dans `UnprocessedItems`).
- Compteurs : `db.Stats()` (transactions, tentatives, retries, nouvelles transactions, conflits, commit_unknown_result, timeouts, marqueurs relus, budgets épuisés, commits et leur durée cumulée) ; `db.SetObserver(fdbx.ObserverFunc(...))` reçoit chaque commit, retry, redémarrage et fin de boucle, avec le contexte de la requête.
- `fdbx.RunIdempotent(ctx, db, Marker{Key, Encode, Decode}, fn)` : D11. Après `commit_unknown_result`, la tentative suivante relit le marqueur ; s'il existe, la réponse stockée est renvoyée sans rejouer. Les marqueurs d'items (`keys.MarkerKey`) sont effacés après 10 min par le job périodique `engine.marker-gc`.
- `\xff/metadataVersion` marche en 7.4.8 : modifiable seulement par `SetVersionstampedValue`, illisible après l'avoir modifiée dans la même transaction (1036), et une lecture non snapshot entre en conflit avec toute modification du cluster. On la lit en snapshot.
- Injection de fautes pour les tests : `db.SetFaults(&fdbx.Faults{})`, puis `UnknownNext(n)` (vrai commit puis `commit_unknown_result`), `TimeoutAfterCommitNext(n)` (vrai commit puis `transaction_timed_out`, suite dans une nouvelle transaction), `RestartNext(n)` (nouvelle transaction au lieu d'`OnError`) ou `ConflictNext(n)`.

### catalog

- Descripteurs JSON sous `('t', nom)` du répertoire `catalog`, préfixe de table alloué par le directory layer (`tables/<id>`), compteurs ItemCount/TableSizeBytes en ajouts atomiques sur 16 shards.
- `Catalog.Table(tr, nom)` : cache invalidé par la version de métadonnées puis par la version du catalogue de la cellule ; conflit de lecture sur le descripteur dans les transactions d'écriture.
- `Catalog.Mutate(ctx, nom, fn)` pour changer un descripteur (TTL, streams, statut d'index) ; `Table.SetExt(nom, v)` pour l'état propre d'un paquet.
- Plan de contrôle idempotent (D11) : `catalog.RunMarked(ctx, c, t0, fn)` pose un marqueur dans l'espace de la table (ramassé par `engine.marker-gc`) ; UpdateTable, Tag/Untag et `Mutate` (donc `streams.Service.Split`) y passent. Rejoués après `commit_unknown_result`, ils répondent la première réponse au lieu de « Table already has an enabled stream » ou « Index is being created ».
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
- Après DeleteTable, les streams restent lisibles 24 h, DISABLED, comme sur Local : les enregistrements vivent hors de l'espace de la table (répertoire `stream-records/<ID de table>`, `State.Records`), une pierre tombale dans le répertoire `streams` (`catalog.StreamHooks.OnDrop`, dans la transaction du drop) les retrouve par nom et label, aussi à côté d'une table recréée sous le même nom ; ListStreams les liste avec un TableName, pas dans la liste de toute la cellule (Local, si : sa première page de 100 se remplit de streams de tables supprimées) ; le job `streams.purge` efface le tout après la rétention (`internal/streams/records.go`). Une table dont l'état date d'avant (sans `Records`) garde ses enregistrements dans son préfixe et les perd au DeleteTable.
- Écarts : `ApproximateCreationDateTime` arrondi à la minute comme Local ; les détails sont dans `internal/streams/doc.go`.

### server : où brancher les autres opérations

- Un fichier par fonctionnalité dans `internal/server`, qui appelle `RegisterFeature(Feature{Name, Order, Setup})` depuis `init` : `query.go` (OrderQuery), `batch.go` (OrderBatch), `transact.go` (OrderTransact), `indexes.go` (OrderIndexes), `ttl.go` (OrderTTL), `streams.go` (OrderStreams). `Setup` enregistre ses handlers (`s.Handle("Query", protocol.TypedPrecheck(...))`, `s.HandleStreams(...)`), ses hooks (`s.Engine.AddHook`, dans l'ordre des features), ses handlers de jobs (`s.Jobs.Register`).
- `unimplemented.go` répond `UnknownOperationException` « An unknown operation was requested. » (comme DynamoDB Local) à toute opération du modèle sans handler. Un nouveau handler prend la place tout seul ; retirer alors son opération de `plannedOwner`, qui ne liste que les opérations sans handler (18 au 22/12/2026 : global tables, Kinesis, Contributor Insights, resource policies), ce que vérifie `TestUnimplementedList`.
- Point d'interception : `s.Intercept(server.Interceptor{Name, Order, Before, After})`, depuis le `Setup` d'une feature ou `server.Config.Interceptors`. Il entoure chaque handler (DynamoDB, Streams, non implémentés) : `Call` donne l'opération, `Tables()`, `Index()`, le principal, le request ID, les tailles, le statut, `Err` (erreur protocole envoyée) et `Capacity` (unités réellement consommées, lecture ou écriture, par table et index, même sans `ReturnConsumedCapacity`). `Before` (ordre croissant : `InterceptObserve` 10 pour métriques et traces, `InterceptAdmit` 20 pour le throttling) peut refuser avec une erreur protocole ; `After` est toujours appelé, en ordre inverse. Exemple dans `internal/server/doc.go`. Les requêtes refusées avant le handler (cible inconnue, JSON invalide, signature) n'y passent pas : `protocol.Metrics` les voit.
- Authentification : `-auth sigv4` vérifie les signatures avec les clés du catalogue (`dynafdbctl keys create`), cache de 10 s ; `-auth none` pour le dev ; `-auth signed` exige une signature sans la vérifier (comme DynamoDB Local : requête non signée = `MissingAuthenticationTokenException`), pour `test/conformance`.

### throttle

- `server.Config.Throttle` (`*throttle.Config`, nil = pas de throttling, la valeur par défaut des tests et de `server.New`) ; le binaire le remplit avec `-throttle=on` (défaut, sémantique du vrai service). `scripts/dev-serve` lance avec `-throttle=off` pour rester comparable à DynamoDB Local, qui ne throttle pas (donc `test/conformance/run.sh` et `test/smoke.py` aussi) ; `scripts/dev-serve 8020 -cell x -throttle=on` pour le tester.
- Buckets (`capacity.Bucket`, horloge injectable) par table et par GSI, lecture et écriture : débit `ReadCapacityUnits`/`WriteCapacityUnits` du catalogue, 300 s de capacité inutilisée gardée, 1 s au départ. Pré-contrôle dans l'intercepteur `InterceptAdmit` (refus si le bucket est à zéro ou en dessous), débit après exécution de `Call.Capacity` (dette permise). Une écriture est refusée si un GSI est vide ; un Query/Scan sur un GSI prend son bucket de lecture. À la demande : `OnDemandThroughput` (absent, 0 ou -1 = pas de max) et le quota de compte par table (40 000).
- Erreurs : `ProvisionedThroughputExceededException` (messages de l'`ErrorFactory` de DynamoDB Local, sans point final) avec `ThrottlingReasons` ; `ThrottlingException` pour le mode à la demande ; `TransactionCanceledException` (raison `ProvisionedThroughputExceeded`) pour les transactions. BatchWriteItem et BatchGetItem : `capacity.Gate` dans le contexte, l'engine renvoie en `Unprocessed*` ce qui ne passe pas, et l'exception seulement si rien ne passe. Rien de tout ça n'est produit par l'oracle : non vérifié.
- Plusieurs pods : heartbeat dans le répertoire `throttle` de la cellule (version de lecture FDB comme horloge, expiration 5 s), le pod de plus petit ID calcule des parts max-min (consommation + marge pour un pod non limité, parts égales entre pods limités), versionnées et acquittées par chaque pod pour que leur somme ne dépasse jamais 1 ; limites des tables rechargées à chaque heartbeat ; UpdateTable s'applique tout de suite sur le pod qui le sert, au heartbeat suivant ailleurs. Approximation décrite dans `internal/throttle/doc.go`. `TestThrottlePrecision` (`container exec -e THROTTLE_PRECISION=1 ...`) mesure débit admis / provisionné avec 2 pods : 1,000 (clients 8/8), 1,000 (14/2), 0,990 (16/0), sur 30 s après 3 s de chauffe (1,001, 1,030, 0,970 en comptant la chauffe).

### obs

- `internal/obs` : un registre Prometheus par processus (jamais le registre global : les tests créent beaucoup de serveurs), branché dans `cmd/dynafdb/flags_obs.go`. Une source par série : `protocol.Metrics` pour les requêtes (toutes, refusées avant le handler comprises), l'intercepteur `InterceptObserve` pour la capacité consommée par table et index et le throttling (déduit du nom d'erreur, quel que soit le refus), `fdbx.Stats` et l'observateur fdbx pour les transactions (commit, taille `Event.Bytes`, retries par code), `catalog.CacheStats`, `jobs.Runner.Observer` et `Runner.Active` pour les pas de jobs.
- Poller de cellule (`obs.CellConfig`, 30 s) : status json FDB (`internal/obs/fdbstatus`, pur, fixture capturée sur le conteneur), file des jobs, retards `ttl.Backlog` et `streams.OldestRecord`. `/readyz` lit le catalogue dans une transaction simple de 2 s (pas de boucle fdbx).
- Cardinalité : 100 tables étiquetées (`-metrics-max-tables`), admises seulement quand elles consomment de la capacité ; les autres et les noms inconnus sont `~other` (nom de table impossible).
- Traces : `internal/obs/otlp`, exporteur OTLP/HTTP JSON écrit avec la bibliothèque standard (le SDK v1.47+ exige Go 1.26, l'exporteur v1.46 tire gRPC). Rien ne tourne sans `-otlp-endpoint`.
- Tests : `scripts/dgo test -race ./internal/obs/...` (scrape après de vraies requêtes, cardinalité, `/readyz` à 503 sur un fichier cluster vers un coordinateur mort, poller, traces avec `traceparent`).

### Clés de GSI multi-attributs

- Un GSI a jusqu'à 4 attributs HASH puis 4 RANGE. `catalog.Index.Multi` (nil pour les autres index) ; `HashAttrs`, `RangeAttrs`, `KeyNames` couvrent les deux formes, `KeySchema` garde le premier HASH et le premier RANGE. Validation du KeySchema dans l'ordre de DynamoDB Local (`catalog/testdata/gen_mgsi_oracle.py`).
- Entrée `keys.GSIMultiKey` : `('g', gsi, h32(h1..hn), h1..hn, r1..rm, pk, [sk])`, composants ordonnés concaténés. Avec un HASH et au plus un RANGE, ce sont les octets de `keys.GSIKey` : les données existantes restent lisibles.
- Query : `expr.CheckMultiKeyCondition` (égalité sur tous les HASH, préfixe de RANGE, opérateur seulement sur le dernier ; messages et ordre de Local, aussi pour `KeyConditions`). Écritures : contrôle par attribut puis tailles cumulées (2048 HASH, 1024 RANGE), aussi sur UpdateItem (Local ne le fait pas). Goldens : `engine/testdata/gen_mgsi_oracle.py` (428 requêtes, dont l'ordre des contrôles des clés à un attribut), rejoués par `TestMultiKeyOracle`.
- Écart voulu : Query additionne les valeurs RANGE (vrai service, mesuré par ExtendDB) ; Local ne contrôle que la dernière.

### PartiQL (P5)

- `internal/partiql` (pur) : lexer, parseur, arbre, contrôles dans l'ordre de DynamoDB Local (ou du vrai service là où ils diffèrent, voir « seconde passe »), plan sous forme d'arbres `expr` (conditions, `expr.Update`). `internal/partiql/exec` les exécute : écritures par `engine.Prepare*` + `engine.Write` (ou `txn.Executor.RunPrepared` pour ExecuteTransaction, jetons et marqueurs de TransactWriteItems), lectures par `engine.ReadRange` (pages de 1 Mo, Limit) et TransactGetItems. Handlers : `internal/server/partiql.go` (`OrderPartiQL`).
- Ajouts aux paquets partagés : `engine/partiql.go` (`ReadRange`, `PointReads`, `CheckTrees`, `CheckFilterProjected`, `CheckStartKey`, `CheckReadKeyPaths`), `expr/partiql.go` (`CheckPathOverlap`, `CondOperand` : une condition comme opérande, évaluée dans `evalOperand`), `txn/partiql.go` (`RunPrepared`, raison `DuplicateItem`).
- Ordre des contrôles, sémantique et écarts : `internal/partiql/doc.go`, `internal/partiql/exec/doc.go`. Goldens : `internal/partiql/testdata/gen_oracle.py` (171 requêtes sur Local) rejoués par `TestPartiQLOracle` (`scripts/dgo test -run TestPartiQLOracle ./internal/server/`).
- Écarts voulus : `DuplicateItemException` (Local : `DuplicateItem`) ; clé dans le filtre d'une lecture par clé refusée (vrai service, Local filtre) ; `ConsumedCapacity` renvoyé (Local jamais) ; NextToken sans expiration et index de lecture hors bornes refusé (Local repart du début). `Call.Tables()` ne voit pas les tables nommées dans les instructions (throttling par table et métriques par table ne comptent pas PartiQL avant exécution).

#### PartiQL, seconde passe (agent partiql2)

- Règle : là où Local et le vrai service diffèrent, on répond comme le vrai service (D13), d'après les attentes de la suite ExtendDB mesurées sur Amazon DynamoDB (non vérifié par nous). Les tests de référence (ceux qui passent sur Local) restent tous verts.
- Erreurs de syntaxe : préfixe + raison du parseur du service (« Unexpected term », « Expected RIGHT_PAREN », « Missing right-hand side expression of infix operator »...), rien après le préfixe si l'instruction ne se lexe pas ; dans ExecuteTransaction, préfixe « Validation failed in TransactStatements[i]: ». Détail : `internal/partiql/doc.go`.
- Positions et emplacements : « at l:c:n » sur Unrecognized function, SET_ADD/SET_DELETE, ORDER BY sur un chemin, IS sur un type refusé ; « under root », « under root.a[1] » sur les littéraux ; ensembles de nombres en double listés comme BigDecimal.toString.
- ExecuteTransaction : membres lus un par un (refus propres, puis mélange lecture/écriture) ; table absente, clé qui ne colle pas, SET/REMOVE d'une clé = raisons d'annulation, rien ne s'exécute. BatchExecuteStatement : seules les instructions traduites comptent pour le mélange. Lectures : règles scan/filtre affinées, une seule clé nommée pour tout le filtre, ORDER BY sans terme de clé de tri = ordre décroissant. Détail : `internal/partiql/exec/doc.go`.
- Contraintes du modèle de requête (longueurs, enums, listes trop longues renvoyées en écho `BatchStatementRequest(...)`) : `internal/partiql/exec/constraints.go`, toutes dans un seul message, dans l'ordre du service.
- Goldens : `gen_oracle.py` garde la réponse de Local et ajoute `ours` (ce qu'on répond, et pourquoi) pour 31 cas ; `gen_oracle.py --ours` recalcule `ours` sans Local.

### Backups et PITR (P5)

- `internal/backup`, branché par `internal/server/backup.go` (`OrderBackup` 75) : CreateBackup, DescribeBackup, ListBackups, DeleteBackup, RestoreTableFromBackup, Update/DescribeContinuousBackups, RestoreTableToPointInTime. Choix et mesures : D14 dans [00-decisions.md](00-decisions.md). Fonctionnement détaillé : `internal/backup/doc.go`.
- Tout est dans le répertoire `backups` de la cellule, jamais dans l'espace de la table : un backup survit à sa table. Un journal des changements par table (hook de mutation, clés versionstampées, 16 shards par hash de la clé de partition) est actif quand `Table.Ext["backup"]` le dit : PITR activé, ou backup à la demande en cours (il garde alors aussi l'image avant).
- Backup à la demande = copie floue par plages (job `backup.copy`), puis remise des images avant du journal, de la plus récente à la plus ancienne (`backup.undo`) : l'image est la table au commit du CreateBackup. PITR = base copiée (`backup.pitr-base`) + journal rejoué jusqu'à la coupe de l'instant T (`backup.restore`, puis `backup.pitr-replay`) ; `backup.maintain` (toutes les minutes) compacte le journal hors fenêtre dans la base et nettoie.
- La table restaurée est `CREATING` (RestoreSummary dans DescribeTable, data plane en ResourceNotFound, DeleteTable/UpdateTable refusés), ses index sont reconstruits par `engine.Apply`, stream, TTL et PITR désactivés.
- Pour l'export : `server.Backup().MaterializeAt(ctx, table, T)` (image cohérente à T dans le store FDB), `ReadTableAt`, `ReadBackup` ; interface `backup.Store` (puts idempotents par clé, scan, drop) à implémenter vers S3.
- Options : `-backup-latest-lag` (5 min, comme DynamoDB ; `3s` pour les tests), `-backup-compact-every`, `-backup-maintain-every`, `-backup-cut-margin` (`cmd/dynafdb/flags_backup.go`).
- DynamoDB Local n'implémente aucune de ces opérations (UnknownOperationException) : les messages viennent des mesures de la suite ExtendDB sur le vrai service, les autres sont marqués « non vérifié » dans le code. Scénario boto3 : `test/backup/scenario.py --dynafdb http://<ip>:8110` (serveur lancé avec `-backup-latest-lag 3s`) compare les tables restaurées à une table de Local. Mesures : `BACKUP_MEASURE=1` (`internal/backup/measure_test.go`) ; prototype `fdbbackup` : `internal/backup/proto_fdbbackup_test.go`. La suite ExtendDB `tests/test_backup_restore_fidelity.py` (exclue de `test/conformance`, Local l'échoue) se lance à la main avec `EXTENDDB_TEST_ENDPOINT=http://<ip>:8110 EXTENDDB_TEST_BACKUP_STORE=none` : 164/187 au 22/12/2026, écarts expliqués dans `internal/backup/doc.go`.

### Conformité hors PartiQL (P5)

- Réponses trouvées par `test/conformance` et vérifiées sur Local, rejouées par `internal/server/conf_misc_test.go` (`scripts/dgo test -run TestConfMisc ./internal/server/`).
- TransactWriteItems (`internal/txn/doc.go`) : contrôles membre par membre (action, expressions et leurs valeurs, valeurs de l'Item ou de la Key, 400 Ko d'un Put ; `txn.MemberFaults`) puis TableName de tous ; clé trop grande = raison `ValidationError` comme le mauvais type ; nom d'attribut de plus de 65 535 octets dans `ExpressionAttributeNames` refusé partout (`expr.MaxAttributeName`) ; `ConsumedCapacity` des transactions trié par date de création des tables.
- Tailles d'expressions des écritures (`engine/exprsize.go`) : `ExpressionAttributeValues` ≤ 2 Mio, chaque expression ≤ 1 Mio placeholders résolus, aussi dans les transactions.
- ARN de table accepté comme `TableName` (`catalog.ResolveTableName`, règles de Local) : opérations d'item, Query, Scan, batchs, DescribeTable ; pas les transactions (Local : table absente).
- UpdateTable : changement de stream + capacité refusé (message de Local), + création ou suppression de GSI refusé (vrai service, non vérifié ; Local accepte).
- Streams : SequenceNumber avec `+`, zéros et chiffres Unicode ; itérateur avec `|` en fin et version `001` ; StreamArn mal formé de 37 à 1024 caractères = « Invalid StreamArn » (vrai service ; Local : ResourceNotFound).
- Corps d'erreur : `__type`, membres en plus, puis le message (vrai service, ExtendDB) ; `SSESpecification.Enabled` lu aussi depuis une chaîne (`protocol.RegisterStringBool`).
- Les comptes de conformité dépendent de `-auth signed` pour les lignes non signées de `test_syntax_fault_message`.

### Export et import S3 (P5)

- `internal/export`, branché par `internal/server/export.go` (`OrderExport` 76) : ExportTableToPointInTime, DescribeExport, ListExports, ImportTable, DescribeImport, ListImports. Fonctionnement, sources des formats et des messages : `internal/export/doc.go`.
- Export : l'état à T (ou les changements d'une période) est construit par des jobs dans le store FDB du backup (`backup/materialize.go` : `PrepareCut`, `PinTx`, `MaterializeTx`, `ChangesTx`), puis `export.files` écrit un fichier `data/*.json.gz` (ou `.ion.gz`) par pas, une tâche par segment, en parallèle entre workers ; `export.finish` écrit les manifestes (disposition de la doc AWS, non vérifiée). Le nom d'un fichier dépend de l'export, de la tâche et du pas : un pas rejoué réécrit le même objet.
- Import : la table est créée `CREATING`, `import.list` liste les objets, `import.load` (une tâche par objet) écrit les lignes par `engine.PreparePut` + `engine.Apply` (GSI construits). Lignes refusées et statut FAILED `ItemValidationError` : comportement mesuré par ExtendDB sur DynamoDB, rejoué par `TestImportRows`.
- Options (`cmd/dynafdb/flags_export.go`) : `-s3-endpoint`, `-s3-region`, `-s3-path-style` (vrai par défaut avec un endpoint), `-s3-access-key`/`-s3-secret-key` (sinon chaîne AWS standard), `-export-min-incremental` (15 min ; `1s` pour les tests). Dépendances : `aws-sdk-go-v2/service/s3` v1.110.0 et `config` v1.33.2 (même cœur v1.45.1 que le SDK DynamoDB), `klauspost/compress` v1.19.1 (ZSTD ; déjà dans le graphe par Prometheus).
- Tests : `scripts/dgo test -race ./internal/export/` (S3 en mémoire, `export.MemStore`). Bout en bout : un serveur S3 dans un conteneur Apple (`minio/minio` n'a pas pu être tiré : 401 « no credentials » sur docker.io alors que d'autres images y passaient, et quay.io a expiré après 5 min ; `versity/versitygw:v1.0.11` marche : `container run -d --name dynafdb-s3-<qui> -e ROOT_ACCESS_KEY=k -e ROOT_SECRET_KEY=s -p 7130:7070 versity/versitygw:v1.0.11 posix /tmp`, joignable depuis `dynafdb-dev` par l'IP du conteneur S3 ou `192.168.64.1:7130`), puis `test/export/scenario.py --dynafdb http://<ip>:8130 --s3 http://localhost:7130 --s3-key k --s3-secret s` (compare les tables importées à une table de Local, vérifie la disposition S3, l'incrémental et le CSV).
- DynamoDB Local n'implémente aucune de ces opérations (UnknownOperationException) : formes de réponses tirées du modèle d'API et de la doc AWS, non vérifiées.

### Vérification de fin de phase (P5)

- Recette refaite le 22/12/2026, état dans `docs/01-plan.md` (P5, « État »). Suites externes : serveur frais `scripts/dev-serve <port> -cell <cellule> -auth signed -admin-listen 0.0.0.0:<port admin>`, puis `CONFORMANCE_OUT=<dossier> DYNAFDB_URL=http://<ip>:<port> test/conformance/run.sh dynafdb` (copier d'abord `tmp/conformance/local` dans `<dossier>` pour garder la même référence), `run.sh report`, comparaison test par test avec `tmp/conformance/dynafdb-failures.tsv`. Référence actuelle : 5 895 / 5 895 ; la précédente (P4, 3 979) est gardée sous `tmp/conformance/*-p4-20261221*`.
- Faux échec rencontré : collision de noms `alternator_Test_<ms>` entre fichiers lancés en parallèle (corrigée dans `run.sh`, voir `test/conformance/README.md`). Par précaution, repartir d'une cellule sans tables : une passe en laisse une quinzaine (tests qui ne nettoient pas), que ListTables et ListStreams verraient.
- Backups et S3 se vérifient à part (Local ne les a pas) : serveur avec `-backup-latest-lag 3s -export-min-incremental 1s -s3-endpoint ...`, puis `test/backup/scenario.py`, `test/export/scenario.py` et `tests/test_backup_restore_fidelity.py` d'ExtendDB (section « Backups et PITR »). Les deux scénarios créent sur Local des tables `backup_*` et `export_*` : sur un Local partagé, en lancer une copie avec un autre préfixe (`P`).

### Écarts connus avec DynamoDB Local

- Table absente : « Cannot do operations on a non-existent table » (DynamoDB Local) ; le vrai service dit « Requested resource not found ». Une seule constante : `catalog.MsgTableNotFound`.
- DeleteTable répond `DELETING` (vrai service), DynamoDB Local `ACTIVE`.
- DeleteItem d'un item absent : DynamoDB Local renvoie toujours ConsumedCapacity, même non demandé ; pas nous.
- Tags et DescribeEndpoints : absents de DynamoDB Local, implémentés d'après le modèle d'API (messages non vérifiés).
- Les détails par paquet sont dans les `doc.go` (catalog, engine, jobs, fdbx, server, streams).
