# Exploiter dynafdb

Ce document couvre le déploiement, le dimensionnement de départ, la mise à jour de FoundationDB et les runbooks. Les décisions sont dans [00-decisions.md](00-decisions.md), l'architecture dans [01-plan.md](01-plan.md) §4 et §6.

État au 2026-12-21, complété le 22/12 après la revue critique (port d'admin, authentification, secrets, délais HTTP, échecs de jobs) : rien n'a été déployé sur un vrai cluster Kubernetes. Le chart est validé statiquement (`helm lint`, `helm template`, `kubeconform -strict` avec le schéma du CRD `FoundationDBCluster`), l'image se construit et ses binaires démarrent. Les chiffres de dimensionnement sont des points de départ, pas des mesures : la campagne YCSB de P4 les remplacera.

## Ce qui tourne

| Élément | Rôle | Passage à l'échelle |
|---|---|---|
| `dynafdb -roles api` | HTTP JSON 1.0, SigV4, expressions, capacité. Sans état. | Ajouter des pods (HPA sur le CPU). |
| `dynafdb -roles worker` | Jobs de fond à bail : backfill de GSI et de TTL, balayage TTL, purge des streams, suppression de tables, GC des marqueurs. | Ajouter des pods ; chaque job est découpé en tâches prises par bail. Il en faut au moins un : seuls les workers enfilent les jobs périodiques. |
| FoundationDB | Toutes les données, le catalogue, les jobs. | Ajouter des processus storage (et log) au `FoundationDBCluster`. |
| `dynafdbctl` | Administration d'une cellule (clés, jobs, index, TTL). Livré dans la même image. | — |

Une cellule est un répertoire `["dynafdb", <cell>]` dans le cluster FDB (`-cell`). Plusieurs cellules peuvent partager un cluster ; `dynafdbctl cells list` les liste.

## Image

`deploy/Dockerfile`, construite depuis la racine du dépôt :

```sh
container build -f deploy/Dockerfile -t dynafdb:0.1.0 .   # Apple container, en dev
docker build -f deploy/Dockerfile -t dynafdb:0.1.0 .      # ailleurs
# release : --build-arg VERSION=1.0.0 --build-arg COMMIT=<sha>, lus par dynafdb -version et dynafdb_build_info
```

- build Go avec cgo contre `libfdb_c` 7.4.8 (paquet `foundationdb-clients` officiel, sha256 vérifié) ;
- runtime `debian:bookworm-slim` avec `libfdb_c.so`, `fdbcli`, `tini`, utilisateur 10001 sans shell ;
- binaires `/usr/local/bin/dynafdb` (point d'entrée) et `/usr/local/bin/dynafdbctl` ;
- `FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster` par défaut, remplacé par le chart.

`.dockerignore` limite le contexte à `go.mod`, `go.sum`, `cmd/` et `internal/` (pas de `tmp/`, qui contient des clones de suites sous AGPL).

## Kubernetes

Le chart Helm est dans `deploy/k8s/dynafdb`. Il suppose l'[opérateur FoundationDB](https://github.com/FoundationDB/fdb-kubernetes-operator) v2.x installé et qui surveille le namespace (la mise en page du `FoundationDBCluster` suit ses exemples au tag v2.41.0). Pour le `ServiceMonitor`, il faut les CRD de prometheus-operator.

```sh
helm template prod deploy/k8s/dynafdb -n dynafdb -f deploy/k8s/dynafdb/values-prod.yaml
deploy/k8s/validate.sh /tmp/out    # lint + template + kubeconform (hors ligne, KUBECONFIG=/dev/null)
```

Ce que le chart crée :

- un `FoundationDBCluster` (`fdb.create`) : image unifiée (`imageType: unified`, le défaut de l'opérateur v2.41.0, posé explicitement), `redundancy_mode`, `storage_engine: ssd-2` (`ssd` en est l'alias en 7.x), comptes de rôles et de processus, ressources par classe (storage, log, stateless), volumes, compte de service et `Role` des pods FDB repris des exemples de l'opérateur ;
- deux `Deployment` : `<release>-dynafdb-api` (`-roles api`, sans `replicas` quand l'HPA est actif) et `<release>-dynafdb-worker` (`-roles worker`) ;
- le fichier cluster : un init container `fdb-kubernetes-monitor` copie la clé `cluster-file` de la ConfigMap `<cluster>-config`, écrite par l'opérateur, dans un `emptyDir` accessible en écriture. C'est ce que recommande l'opérateur : le client réécrit le fichier quand les coordinateurs changent. Le pod attend dans l'init container tant que la ConfigMap est vide ;
- un `HorizontalPodAutoscaler` sur le CPU de l'API, un `PodDisruptionBudget` par rôle, un `Service` pour l'API et un `Service` headless pour le port d'admin ;
- une `NetworkPolicy` sur les pods FDB : y accèdent les pods dynafdb (port 4500 avec TLS, 4501 sans), les pods FDB entre eux (tous ports) et l'opérateur (tous ports, sélecteur réglable). FDB n'est pas une frontière de sécurité (plan §4.12) ;
- une `NetworkPolicy` optionnelle sur les pods dynafdb (`dynafdb.networkPolicy.enabled`, active dans `values-prod.yaml`) : port API ouvert à `apiFrom` (à tous si vide ; l'API entre régions passe aussi par ce port), port d'admin réservé à `adminFrom` (vide : aucun pod ; y mettre Prometheus pour le `ServiceMonitor`). Les sondes du kubelet viennent du nœud, que la plupart des CNI laissent passer ; sinon, ajouter le CIDR des nœuds à `adminFrom` (exemple commenté dans `values.yaml`) ;
- un `ServiceMonitor` optionnel (`/metrics` sur le port d'admin).

Sondes : `/healthz` (vivant) et `/readyz` (FDB joignable, catalogue lisible, 503 pendant la vidange) sur le port d'admin `-admin-listen` (9100, `internal/obs`), qui sert aussi `/metrics`, sur les deux rôles ; pprof seulement avec `-admin-pprof` (un profil du tas peut montrer des items ; `/debug/pprof/cmdline` répond toujours 404). Le binaire écoute par défaut sur `127.0.0.1:9100` ; le chart passe `-admin-listen=:<port>` pour les sondes et Prometheus. Ce port n'est pas authentifié : le restreindre par la `NetworkPolicy` ci-dessus. Avec `dynafdb.admin.enabled=false`, le chart passe `-admin-listen=` et l'API garde des sondes TCP sur son port.

Délais HTTP : `-http-read-timeout` (1 min, requête entière), `-http-write-timeout` (2 min, API seulement ; relevé à read + 3 × `-fdb-retry-budget` s'il est laissé par défaut, refus au démarrage s'il est donné plus bas), `-http-idle-timeout` (2 min) ; 0 coupe chacun.

Arrêt d'un pod : `preStop` attend 5 s que le pod sorte des endpoints, puis SIGTERM vide le serveur HTTP en 10 s au plus ; `terminationGracePeriodSeconds` vaut 30 s. Un worker finit son pas en cours (une transaction de moins de 5 s) ; tué net, il ne perd rien, son bail expire en 10 s et un autre reprend.

Les horloges des workers doivent être synchronisées (NTP) : les baux des jobs sont datés en temps mural (voir `internal/jobs/doc.go`). Celles de tous les processus d'une cellule aussi : le GC des marqueurs d'idempotence et l'expiration des `ClientRequestToken` (10 min) comparent l'horloge de l'écrivain à celle du GC, et supposent un écart bien inférieur à 10 min moins la plus longue boucle de retry. Garder `-fdb-retry-budget` loin de 10 min.

## Authentification et secrets

- `-auth sigv4` vérifie la signature de chaque requête avec les clés du catalogue (`dynafdbctl keys create`) et n'accepte que les signatures dont la portée est la région `-region`, dans tous les modes (une cellule, `-cells`, `-peer-regions`) : une autre région reçoit `InvalidSignatureException` « Credential should be scoped to a valid region. », comme sur DynamoDB. `X-Amz-Target` doit être signé (tous les SDK le font) : sans cela, la cible pouvait passer de GetItem à DeleteItem sans casser la signature.
- Chaque clé porte ses droits : des règles `actions:tables`, tout le reste est refusé (`AccessDeniedException`, comme IAM).

  ```sh
  dynafdbctl -cell prod keys create -name catalogue -allow '@read,@write:produits,produits-*'
  dynafdbctl -cell prod keys create -name rapports -allow '@read:*' -allow 'ExportTableToPointInTime:*'
  dynafdbctl -cell prod keys create -name exploitation -admin
  dynafdbctl -cell prod keys rights <clé> -allow '@read:produits'   # remplace les droits
  ```

  Une action est un nom d'opération, un préfixe (`Describe*`), `*` ou un groupe (`@read`, `@write`, `@stream`) ; une table est un nom exact, un préfixe (`produits-*`) ou `*`. Transactions, batchs et PartiQL sont vérifiés table par table, avec l'action de chaque élément. Une opération sans table (`ListTables`) demande `*`. Pas de politique IAM ni de condition. Avec `-cells`, les clés de `-placement-root` valent pour toutes les cellules. Le secret n'est montré qu'à la création. Une clé créée avant les droits n'en a aucun : lui en donner avec `keys rights`.
- `-auth none` et `-auth signed` acceptent n'importe qui. Le binaire refuse de démarrer ainsi sur une autre adresse que la boucle locale, sauf avec `-insecure`.
- Les secrets des clés d'accès sont chiffrés dans FDB (AES-256-GCM) avec une clé maîtresse gardée hors de FDB : fichier `-master-key-file` ou variable `DYNAFDB_MASTER_KEYS`, `dynafdb.masterKey.secretName` dans le chart. **Garder une copie de cette clé hors du cluster** : sans elle, aucune clé d'accès ne marche après une restauration.
- TLS de l'API : `-tls-cert` et `-tls-key` (`api.tls.secretName`), relus toutes les 30 s au plus tôt, donc un renouvellement ne demande pas de redémarrage. Sans TLS, les requêtes sont signées mais les items passent en clair.
- TLS de FoundationDB : `fdb.tls`. Qui atteint un processus FDB lit et écrit tout, clés comprises ; le port 4500 n'accepte que les certificats signés par `ca.crt`. L'opérateur a besoin du sien (`FDB_TLS_CERTIFICATE_FILE`, `FDB_TLS_KEY_FILE`, `FDB_TLS_CA_FILE`).
- Export et import S3 utilisent les droits du serveur : ils sont refusés sauf vers les buckets ou préfixes de `-s3-buckets` (`dynafdb.s3Buckets`).
- Plafonds : `-max-inflight-body-bytes` (256 Mio de corps de requêtes en mémoire, 503 au-delà), `-max-connections` (10 000). Une requête refusée sur ses en-têtes n'est pas lue au-delà de 64 Kio.
- Journal d'audit (`-audit-log`, stdout par défaut, lignes JSON `"msg":"audit"`) : opérations sur les tables, backups, exports et réglages, refus d'accès, échecs d'authentification (10 par seconde au plus, les autres sont comptés dans `suppressed`). Les lectures et écritures d'items réussies n'y sont pas, ni aucune valeur d'item. Ce que fait `dynafdbctl` n'y passe pas : le journal d'audit de Kubernetes (`exec`) le couvre.
- Au repos, FDB n'écrit pas chiffré : `StorageClass` et buckets de sauvegarde chiffrés.
- Secrets (clés S3 d'export et d'import, secret du groupe de régions) : dans `dynafdb.env` depuis un `Secret` Kubernetes (`valueFrom.secretKeyRef` vers `DYNAFDB_S3_ACCESS_KEY`, `DYNAFDB_S3_SECRET_KEY`, `DYNAFDB_REGION_SECRET`), ou par fichier (`-s3-secret-key-file`, `-region-secret-file`), jamais dans `extraArgs` : `-s3-secret-key` marche encore mais se voit dans la spec du pod et dans `ps`.

### Préparer la production

```sh
echo "k1 $(openssl rand -base64 32)" > keys        # à copier dans le coffre de l'équipe, puis à effacer
kubectl -n dynafdb create secret generic dynafdb-master-key --from-file=keys
```

Puis les Secrets `dynafdb-api-tls` (type `kubernetes.io/tls`) et `dynafdb-fdb-tls` (`tls.crt`, `tls.key`, `ca.crt`), que cert-manager sait produire, et le certificat de l'opérateur. Vérifier le contexte `kubectl` avant chaque commande.

### Changer une clé d'accès

Une clé désactivée cesse de marcher en 10 s au plus (cache des pods).

1. `keys create` avec les mêmes droits, livrer la nouvelle clé à l'application.
2. Quand le journal d'audit et l'application ne montrent plus l'ancienne : `keys disable <ancienne>`, attendre, puis `keys delete`.

Clé compromise : `keys disable` tout de suite, puis chercher `"access_key":"<clé>"` dans le journal d'audit. Les lectures et écritures d'items réussies n'y figurent pas.

### Changer la clé maîtresse

1. Ajouter la nouvelle en **première** ligne du Secret, garder l'ancienne dessous. Redémarrer les pods (`kubectl rollout restart`).
2. `dynafdbctl -cell <c> keys rewrap` rechiffre tous les secrets ; `keys list` montre la clé maîtresse de chacun.
3. Retirer l'ancienne ligne, redémarrer. La garder au coffre tant qu'une sauvegarde d'avant l'étape 2 peut servir.

Clé maîtresse compromise : la changer ne suffit pas, il faut aussi changer toutes les clés d'accès.

### Passer un cluster FDB existant en TLS

Suit la procédure de l'opérateur, jamais jouée ici sur Kubernetes.

1. Certificat de l'opérateur, puis `fdb.tls.secretName` : les pods redémarrent avec leurs certificats, toujours en clair.
2. `fdb.tls.enabled=true` et `fdb.tls.migrating=true` : les deux ports restent ouverts pendant la conversion.
3. Une fois le cluster réconcilié et le fichier cluster en `:tls`, `fdb.tls.migrating=false`.

### Format des données

Chaque cellule porte un numéro de format (1 pour la v1). Un binaire qui en attend un autre refuse de démarrer au lieu d'écrire : revenir à la version qui correspond aux données.

## Backups et PITR

- `-backup-cut-margin` (1 min) doit valoir au moins `-fdb-retry-budget` + 10 s (la dernière tentative d'une transaction, 5 s, plus le décalage d'horloge entre processus) : laissée par défaut, elle y est relevée avec un avertissement ; donnée plus bas, refus au démarrage. `-backup-latest-lag` (5 min) doit valoir au moins la marge, car un instant plus récent que la marge n'a pas encore de coupe stable (une écriture demandée avant peut encore commiter) : deux restaurations ou exports incrémentaux du même instant pourraient différer. Laissé par défaut, il est relevé à la marge ; donné plus bas, simple avertissement (réglage de test, comme `-backup-latest-lag 3s`). Tous les processus d'une cellule doivent avoir la même marge, le même retard et le même budget. `-backup-read-pin-lease` (5 min) : durée de vie sans progrès de l'épingle d'une lecture d'export (`MaterializeAt`), au-delà de laquelle la maintenance la retire.

## Dimensionnement de départ

`values-prod.yaml`, à corriger avec les mesures de P4 :

| Composant | Départ | Pourquoi |
|---|---|---|
| FDB storage | 6 processus, 2 CPU, 8 Gio, 512 Gio de SSD chacun | Redondance `double` : chaque octet est sur deux processus, sur deux machines (`faultDomain` `kubernetes.io/hostname`). Garder de la place libre : FDB ralentit avant d'être plein (voir « Disque plein »). |
| FDB log | 3 rôles log, 4 processus (un de rechange), 128 Gio | Les logs reçoivent chaque commit ; un processus de rechange évite une recovery longue quand un pod tombe. |
| FDB stateless | 6 processus, 2 CPU, 4 Gio | 2 commit proxies, 1 GRV proxy, 1 resolver, plus cluster controller, master, ratekeeper et data distributor. |
| API | 3 à 20 pods, 2 CPU demandés, 4 Gio max, HPA à 70 % du CPU | Le CPU de l'API (JSON, expressions, SigV4) monte avant FDB sur les petites requêtes. |
| Workers | 2 pods, `-worker-concurrency 8` | Les backfills et le TTL se répartissent par tâches ; plus de workers accélèrent un backfill de GSI. |

`GOMEMLIMIT` prend la limite mémoire du conteneur ; Go 1.25 cale `GOMAXPROCS` sur la limite CPU du cgroup.

En dev (`values-dev.yaml`) : redondance `single`, un processus storage et un log, faux domaines de panne, AIO coupé (comme les exemples de l'opérateur), une API sans HPA, un worker, `-auth none -insecure`.

## Plusieurs processus en local

`scripts/dev-cluster` lance dans le conteneur de dev N processus API et M workers sur une cellule, avec un répartiteur en option :

```sh
scripts/dev-cluster start -port 8040 -cell bench -api 3 -workers 2 -lb
scripts/dev-cluster status -port 8040
scripts/dev-cluster stop -port 8040
```

Avec `-lb`, le répartiteur (`deploy/dev/lb`, round-robin par requête, en-tête `Host` conservé pour SigV4, `GET /__lb/stats` pour voir la répartition) écoute sur le port donné et les API sur les suivants. Le script affiche aussi la liste des API : un client qui répartit lui-même ses connexions s'en sert directement et évite un saut. Les 6 CPU du conteneur sont partagés avec les 3 processus FDB et le générateur de charge : au-delà de 2 ou 3 API, la mesure dit surtout que le conteneur sature.

## Mettre FoundationDB à jour

Décision D3 : on développe sur 7.4 et on ne passe en 8.0 qu'après l'avoir fait tourner sur un cluster de test. Les étapes ci-dessous suivent la documentation de l'opérateur (`docs/manual/upgrades.md` au tag v2.41.0) ; rien n'est vérifié chez nous.

Correctif dans la même version (7.4.8 → 7.4.x) : compatible au niveau protocole. On change `fdb.version` ; l'opérateur redémarre les processus. Les clients 7.4 continuent.

Changement de version mineure (7.4 → 8.0) : incompatible, tous les processus redémarrent en même temps, et un client qui ne parle que 7.4 perd le cluster.

1. Sauvegarder (voir plus bas) : l'opérateur ne sait revenir qu'à un correctif plus ancien de la même version, pas de 8.0 à 7.4.
2. Charger la bibliothèque 8.0 dans les clients avant le passage : `fdb.extraClientVersions: [{version: "8.0", monitorTag: "8.0.1"}]`. Le chart ajoute un init container qui copie `libfdb_c` 8.0 dans `/var/dynamic-conf/lib/multiversion` et pose `FDB_NETWORK_OPTION_EXTERNAL_CLIENT_DIRECTORY` : c'est le client multi-version de FDB. Rouler les pods dynafdb. Non vérifié : qu'une `libfdb_c` 8.0 accepte l'API 740 que sélectionne dynafdb (question Q5).
3. Vérifier que l'opérateur voit les clients compatibles : avant une mise à jour incompatible il lit les versions que supportent les clients connectés (`status json`, `cluster.clients.supported_versions`) et diffère tant qu'un client ne supporte pas la cible (« Deferring reconciliation due to unsupported clients », `controllers/check_client_compatibility.go`). Le groupe de traces (`FDB_NETWORK_OPTION_TRACE_LOG_GROUP`, posé par le chart au nom de la release) sert à reconnaître les clients dynafdb dans ce rapport.
4. Passer `fdb.version` à 8.0.x. Prévoir une courte indisponibilité pendant le redémarrage commun ; les requêtes en cours réessaient pendant `-fdb-retry-budget` (10 s), au-delà elles répondent 503 et les SDK réessaient.
5. Reconstruire l'image avec `FDB_VERSION=8.0.x` (bibliothèque principale 8.0), la déployer, puis retirer `extraClientVersions`. Passer à l'API 800 est un changement de code à part (`fdbx.APIVersion`).

## Sauvegarde

Les backups de l'API (CreateBackup, PITR) sont faits par dynafdb lui-même, dans FDB (décision D14, à confirmer ; `internal/backup`) : ils ne protègent pas d'une perte du cluster. Pour ça, il faut la sauvegarde du cluster FDB entier, `fdb.backup` dans le chart : un `FoundationDBBackup` de l'opérateur, dont les agents copient en continu vers un stockage de type S3. Elle restaure toutes les cellules d'un coup, backups de l'API et historique PITR compris.

À mettre en place :

- Le bucket dans un autre domaine de panne que le cluster, avec une règle de rétention : ni l'opérateur ni dynafdb ne suppriment les vieux fichiers (`fdbbackup expire` le fait).
- Trois secrets : les identifiants du stockage, les certificats (`ca.crt` doit contenir la CA du cluster **et** celle du stockage), la clé de chiffrement des fichiers. L'opérateur lance lui-même `fdbbackup` : son pod a besoin des mêmes fichiers, aux mêmes chemins.
- Hors du cluster, une copie de la clé de chiffrement et de la clé maîtresse de dynafdb. Sans la première, la sauvegarde ne se lit pas ; sans la seconde, aucune clé d'accès ne marche.
- L'alerte `DynafdbFDBBackupStale` ([observability.md](observability.md)).

Mesuré par `test/restore` sur un petit cluster d'un seul processus (2027-01-01, FDB 7.4.8) : 24 à 27 s d'écritures perdues, service rendu en 23 à 29 s. Le temps de restauration dépend du volume : le mesurer sur le vôtre. Le chart est validé contre les schémas de l'opérateur, pas encore essayé sur un vrai cluster Kubernetes, ni vers un vrai S3.

### Restaurer après la perte du cluster

1. Arrêter dynafdb : aucun pod ne doit toucher le nouveau cluster avant la fin. Un serveur qui démarre crée sa cellule, et `fdbrestore` refuse une base non vide. Installer avec `api.hpa.enabled=false`, `api.replicas=0`, `worker.replicas=0`.
2. Créer un cluster FDB vide, avec `fdb.backup.state=Stopped` (les agents servent à restaurer) et un `fdb.backup.backupName` **nouveau** : le nouveau cluster ne doit pas écrire dans la sauvegarde de l'ancien.
3. Depuis un pod d'agents, trouver la sauvegarde puis la restaurer. Sans `-v`, elle revient au dernier instant possible.

   ```sh
   fdbbackup list -b 'blobstore://<clé>@<hôte>/?bucket=<bucket>'
   fdbbackup describe -d '<URL>'
   fdbrestore start --dest-cluster-file "$FDB_CLUSTER_FILE" -r '<URL>' --encryption-key-file /var/backup-key/key -w
   ```

4. **Avancer la version du cluster** d'un jour au-delà de la version que `fdbrestore` affiche (« Restored to version N ») :

   ```sh
   fdbcli --exec "advanceversion $((N + 86400000000))"
   ```

   Ne pas sauter cette étape. Les numéros de séquence des streams sont des versions FDB, et l'ancien cluster était allé plus loin que sa dernière sauvegarde. Un consommateur arrivé jusque-là ne verrait pas les premiers enregistrements du nouveau cluster, sans aucune erreur (60 sur 60 dans le test). Si la sauvegarde avait plus d'un jour de retard, ajouter 86 400 000 000 par jour. Les lectures attendent ensuite une dizaine de secondes, une fois.
5. Remettre les pods dynafdb, attendre `/readyz`, contrôler `dynafdbctl status` et quelques tables.
6. Passer `fdb.backup.state` à `Running` et vérifier que l'alerte se tait.

Ce qui est perdu : les écritures faites après le dernier instant sauvegardé, y compris celles déjà lues dans un stream. Une transaction de cette période renvoyée avec son `ClientRequestToken` s'applique de nouveau, ce qui est voulu. Les tables globales (`-peer-regions`, expérimental) ne sont pas couvertes : l'autre région a pu garder des écritures que celle-ci a perdues.

## Runbooks

Outils, dans n'importe quel pod dynafdb (ils lisent `FDB_CLUSTER_FILE`) :

```sh
dynafdbctl -cell <c> status            # disponibilité du cluster, tables
dynafdbctl cells list                  # cellules, tables, jobs en attente, échoués, abandonnés
dynafdbctl -cell <c> jobs list         # jobs de fond
dynafdbctl -cell <c> jobs show <id>    # tâches, pas faits, échecs, dernière erreur
fdbcli --exec 'status details'         # état FDB
fdbcli --exec 'status json'            # tout, dont qos et data
```

`dynafdbctl` refuse une cellule qui n'existe pas au lieu de la créer (`status`, `jobs`, `index`, `ttl` ; `keys` la crée toujours, pour préparer une cellule avant le premier démarrage).

### FDB indisponible

Symptômes : les requêtes répondent 503 `ServiceUnavailable` après 10 s (budget de retry épuisé), `/readyz` échoue, `dynafdbctl status` affiche `available=false` ou ne répond pas.

1. `fdbcli --exec 'status details'` depuis un pod dynafdb. « Unable to locate a cluster controller » ou un timeout : les coordinateurs ne sont pas joignables. Vérifier les pods FDB et l'état du `FoundationDBCluster` (conditions des process groups : `MissingProcesses`, `PodFailing`).
2. Un pod dynafdb seul en échec alors que `fdbcli` marche ailleurs : fichier cluster périmé. L'init container recopie la ConfigMap au redémarrage du pod ; le supprimer suffit.
3. Une `NetworkPolicy` modifiée : les pods dynafdb doivent atteindre les pods FDB sur 4500 et 4501.
4. Recovery en cours (`status` le dit) : attendre. Les écritures déjà parties réessaient ; un `commit_unknown_result` est absorbé par les marqueurs d'idempotence (D11) tant que la requête finit dans son budget de retry. Une requête qui épuise son budget après une tentative qui a pu commiter répond 503 : le SDK la renvoie comme une nouvelle requête, et une écriture non idempotente (`ADD`) peut alors s'appliquer deux fois ; seuls TransactWriteItems et ExecuteTransaction avec `ClientRequestToken` en sont protégés.

### Le ratekeeper limite

Symptômes : latence en hausse sur toutes les tables à la fois, pas d'erreur côté FDB, `status json` montre `cluster.qos.performance_limited_by` autre que `workload` (par exemple `storage_server_write_queue_size`, `log_server_write_queue`, `storage_server_durability_lag`).

1. Lire `performance_limited_by.name` et `qos.worst_queue_bytes_storage_server` / `worst_queue_bytes_log_server` dans `status json`.
2. Files des storage servers : les disques ou le CPU des storage ne suivent pas. Ajouter des processus storage (`fdb.processCounts.storage`), vérifier la classe de stockage.
3. Files des logs : même chose côté log (`fdb.processCounts.log`, disques des logs).
4. Si un job de fond en est la cause (backfill de GSI sur une grosse table, balayage TTL massif), baisser `worker.concurrency` ou le nombre de workers le temps qu'il passe. Le throttling RCU/WCU par table se fait dans dynafdb (D9), pas dans FDB.

### Job bloqué

Symptômes : `cells list` ou `jobs list` montre un job `FAILED`, ou `PENDING` qui n'avance plus (`jobs show` : le nombre de pas ne bouge pas).

1. `dynafdbctl -cell <c> jobs show <id>` : la colonne `ERROR` donne la dernière erreur de chaque tâche. Un job passe `FAILED` après 5 pas en échec d'affilée sur une même tâche (`MaxFailures` du handler, 20 pour la plupart des jobs d'export et d'import) : erreur du handler, erreur FDB non réessayée (par exemple `transaction_too_large`) ou budget de retry épuisé (`-fdb-retry-budget` : le pas a conflicté ou expiré sans arrêt). Les conflits passagers sont réessayés dans le pas et ne comptent pas ; un pas validé remet le compteur à zéro.
2. `PENDING` sans progrès : vérifier qu'au moins un worker tourne (`worker.replicas`) et que son journal ne montre pas `jobs: task ... err`. Une tâche dont le worker est mort repart après l'expiration du bail (10 s).
3. Corriger la cause (table absente, bug, ressource), puis `dynafdbctl -cell <c> jobs retry <id>` : le job repasse `PENDING`, chaque tâche reprend après son dernier pas validé (rien n'est rejoué), les compteurs d'échecs repartent de zéro.
4. Pour arrêter un job : `dynafdbctl -cell <c> jobs abort [-reason r] <id>`. Il passe `ABORTED` ; un pas en cours sur un worker entre en conflit et ne valide rien. Abandonner un backfill laisse son GSI en `CREATING` ou son TTL en `ENABLING` : voir les deux runbooks suivants. Un job de backup ou de restauration (`backup.copy`, `backup.undo`, `backup.restore`, `backup.pitr-replay`, `backup.pitr-compact`) `FAILED` ou `ABORTED` n'attend pas : la maintenance suivante (1 min) passe le backup `DELETED`, supprime la table cible et lève l'épingle PITR (D21) ; un `jobs retry` n'a d'effet qu'avant ce passage. Une copie de base PITR (`backup.pitr-base`) `FAILED`, `ABORTED` ou supprimée repart dans une nouvelle base, tout de suite la première fois puis avec un délai qui double de 1 min à 1 h ; pendant ce délai, un `jobs retry` reprend la copie où elle s'était arrêtée ; désactiver le PITR arrête les reprises, et les restaurations disent la dernière erreur. Un job d'export ou d'import (`export.*`, `import.*`) qui passe `FAILED` termine l'export ou l'import `FAILED` dans la même transaction, un `backup.materialize-*` d'un export au pas suivant (job `export.fail`) (épingle levée, images supprimées, table importée `ACTIVE`) ; un job `ABORTED` le laisse `IN_PROGRESS` : le relancer (`jobs retry`). Les épingles de lecture (`read-…`, `MaterializeAt`) expirent après 5 min sans progrès (`-backup-read-pin-lease` ; une épingle posée par une version antérieure, sans bail, a 1 h) et la lecture échoue alors. Les jobs finis (`DONE`, `FAILED`, `ABORTED`) sont effacés après 24 h.

### GSI bloqué en CREATING

Symptômes : `DescribeTable` montre un GSI `CREATING` qui ne passe pas `ACTIVE`, les Query sur l'index répondent « Cannot read from backfilling global secondary index », un nouvel `UpdateTable` sur les index est refusé (« Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table »).

1. `dynafdbctl -cell <c> jobs list` : trouver le job `index.backfill` de la table (ses paramètres donnent la table et l'index : `jobs show`).
2. S'il est `FAILED` et que la cause est corrigée : `jobs retry <id>`. À la fin, l'index passe `ACTIVE` dans la transaction du dernier pas.
3. Sinon, abandonner la création : `dynafdbctl -cell <c> index abort <table> <index>`. L'index sort du descripteur avec ses entrées (un `ClearRange`), les définitions d'attributs qui ne servent plus disparaissent, ses jobs non finis passent `ABORTED`, et les caches de toutes les API sont invalidés au commit. La table reprend les `UpdateTable`. Un GSI `ACTIVE` est refusé (le supprimer par `UpdateTable`). La commande marche aussi pour un GSI resté `DELETING`.
4. Après une reprise ou un incident, vérifier l'index : `dynafdbctl -cell <c> index check <table> <index>`. Le code de sortie vaut 3 s'il trouve des écarts ; `-repair` les corrige (voir plus bas).

### TTL bloqué en ENABLING

Symptômes : `DescribeTimeToLive` reste `ENABLING`, `UpdateTimeToLive` répond « Time to live has been modified multiple times within a fixed interval ».

1. `jobs list` : le job `ttl.backfill` de la table est `FAILED` ou absent.
2. Relancer l'activation : `dynafdbctl -cell <c> ttl reset <table>`. Nouvelle génération, nouveau job de backfill dans la même transaction, l'ancien job passe `ABORTED` ; le TTL passe `ENABLED` à la fin du nouveau job.
3. Ou couper le TTL : `dynafdbctl -cell <c> ttl reset -disable <table>`. Le TTL passe `DISABLED` et son index est effacé, comme un `UpdateTimeToLive` de désactivation. La génération est gardée : un vieux job relancé par erreur ne peut pas marquer une activation suivante `ENABLED`.

### Cohérence d'un index

`dynafdbctl -cell <c> index check [-repair] [-json] [-batch n] <table> <index>` compare un GSI ou un LSI à la table, en deux passes de transactions courtes :

- chaque entrée de l'index est décodée, son item relu dans la même transaction et sa clé d'entrée attendue comparée octet par octet : entrée sans item, item qui ne devrait pas être indexé, ou clé différente, c'est une entrée orpheline ;
- chaque item de la table qui doit être indexé voit son entrée cherchée dans la même transaction : absente, c'est une entrée manquante (cette passe est sautée pour un GSI `CREATING`, dont le backfill n'a pas fini).

Chaque verdict compare des lectures d'une seule transaction, donc la table peut rester en service : une écriture concurrente ne produit pas de faux écart. `-repair` écrit la correction dans la transaction qui l'a trouvée (une écriture concurrente du même item la fait recommencer). Le rapport donne les compteurs et jusqu'à 20 exemples (clé de l'item, raison).

### La latence p99 monte

1. Une seule table ou toutes ? Toutes : regarder d'abord le ratekeeper (plus haut) et le CPU des pods API (l'HPA est-il au maximum ?).
2. Conflits : les compteurs de `fdbx` (conflits, retries, nouvelles transactions, budgets épuisés) exposés par les métriques. Beaucoup de conflits sur une table : une clé très écrite. FDB déconseille de modifier une même clé plus de 10 à 100 fois par seconde (plan §3) ; c'est un écart assumé avec DynamoDB. Côté client : répartir les écritures sur plusieurs clés.
3. Latence de commit FDB (`status json`, `cluster.latency_probe`) : si elle monte avec le reste, le goulot est dans FDB (disques des logs, files des storage).
4. GC Go : une latence en dents de scie sur des pods proches de leur limite mémoire. Relever la limite mémoire (`GOMEMLIMIT` la suit).
5. Un job de fond lourd (backfill, purge, balayage TTL) en même temps : réduire `worker.concurrency`.

### Disque plein

Symptômes : écritures de plus en plus lentes puis refusées, `status details` signale des storage servers presque pleins ; le ratekeeper limite (`storage_server_min_free_space` ou proche) avant que le disque soit réellement plein. Seuils exacts à vérifier dans la documentation FDB de la version déployée.

1. `status json` : `cluster.data.total_kv_size_bytes`, et l'espace libre par processus storage.
2. Ajouter des processus storage (`fdb.processCounts.storage`) : le data distributor redistribue les données, ce qui demande du temps et un peu de place. Ou agrandir les volumes si la classe de stockage le permet (`fdb.storage.volumeSize`, suivant le support de l'opérateur).
3. Libérer : `DeleteTable` efface une table d'un `ClearRange` ; FDB rend l'espace en arrière-plan, pas tout de suite. Les streams gardent 24 h d'enregistrements (job `streams.purge`, chaque minute) : un job de purge `FAILED` fait grossir la table, à relancer (`jobs retry`).
4. Les logs aussi ont des disques : une file de log qui ne se vide pas (un storage server en panne) remplit leur volume.

## Cellules, migration, multi-région (P6)

Vérifié seulement dans le conteneur de dev (un Mac, boucle locale, aucune vraie latence WAN, jamais sur Kubernetes) : ces runbooks décrivent ce que le code fait et ce qu'on a vu marcher en labo, pas une exploitation éprouvée. Détails : `internal/placement/doc.go`, `internal/migrate/doc.go`, `internal/globaltables/doc.go`, `internal/mrec/doc.go`, [multi-region.md](multi-region.md), [global-tables.md](global-tables.md) ; décisions D16 à D19 et D22.

### Déployer plusieurs cellules

- Un processus sert toutes les cellules : `dynafdb -cells a=/fdb/a.cluster,b=/fdb/b.cluster -placement-root placement` (annuaire dans le cluster de la première cellule, sauf `-placement-cluster-file`). Tous les pods d'un déploiement reçoivent la même liste. Sans `-cells`, le processus sert une cellule comme avant ; ne jamais mélanger les deux modes sur les mêmes cellules (un processus sans `-cells` contourne la garde de création).
- Ajouter une cellule : l'ajouter à `-cells` sur tous les pods et les redémarrer ; elle s'enregistre dans l'annuaire au démarrage et `-placement-policy least-loaded` (défaut) y envoie les nouveaux comptes. Les tables existantes ne bougent pas toutes seules : les déplacer une par une (plus bas).
- Où est une table : `dynafdbctl -cluster-file <annuaire> -placement-root placement placement list [-cell c]` ; tables par cellule : `placement cells`. Forcer la cellule d'une table avant sa création : `placement pin <table> <cellule>` ; celle d'un compte : `placement home <groupe> <cellule>`.
- Une cellule dont le cluster tombe ne rend pas le pod non prêt (`/readyz` ne lit que l'annuaire) : ses tables répondent 503 après le budget de retry, les autres cellules servent. Métriques : séries `cell="<nom>"`, compteurs du routeur `dynafdb_placement_*`.
- Une transaction sur des tables de deux cellules est refusée (`ValidationException` « Transaction request cannot include tables placed in different cells: … », D16) : garder `-placement-colocate account` et ne pas séparer les tables d'un compte qui fait des transactions entre elles.

### Déplacer une table

```sh
dynafdbctl -cluster-file <annuaire> -placement-root placement tables migrate -wait <table> <cellule>
dynafdbctl ... tables status [-json] [<table>]   # étape, tours, items, fence
dynafdbctl ... tables abort <table>              # avant la publication seulement
```

- Il faut au moins un pod `-roles worker` avec `-cells` : c'est lui qui fait le travail (bail de 15 s, repris par un autre pod si le sien meurt).
- Refus (FAILED, rien n'a changé) : table pas `ACTIVE`, index en création ou suppression, TTL en transition, backup à la demande en cours de création, restauration PITR ou export qui lit son historique, réplica de global table, déplacement déjà en cours, table déjà dans la cible. Attendre la fin de l'opération en cours et redemander.
- Pendant le fence (quelques dizaines de ms à quelques centaines mesurées), les requêtes attendent dans le routeur ; au-delà du budget de retry (`-fdb-retry-budget`), 503. Exceptions connues : une instruction de `BatchExecuteStatement` sur la table reçoit `ResourceNotFoundException` et `ListTables` l'omet pendant cette fenêtre. Un `BatchWriteItem` de plusieurs transactions coupé par le fence n'est pas rejoué : ses groupes validés dans la source comptent traités, le reste revient dans `UnprocessedItems` (le SDK le renvoie, vers la cible).
- La copie va à la vitesse du runner de la cible, sans limite de débit : sur un même cluster, elle ralentit les requêtes de la table (p50 de 4 à 39 ms mesuré pour 1 Go). La lancer en heures creuses ; vérifier la marge mémoire du cluster cible (un cluster d'un processus à `--memory 2GiB` est mort en recevant 1 Go).
- Ce qui ne suit pas la table : les backups à la demande (restent lisibles et restaurables dans l'ancienne cellule), l'historique PITR (repart de zéro dans la cible), les buckets de throttling. La source garde ses données `-migrate-cleanup-grace` (1 min) puis le job `migrate.cleanup` les efface.
- Bloqué en COPYING ou CATCHUP : `dynafdbctl -cell <cible> jobs list` (jobs `migrate.copy`, `migrate.catchup`), runbook « Job bloqué » ; ou `tables abort`.

### MRSC : cluster FDB multi-région

- Topologie (D17) : deux régions de données, chacune avec un satellite synchrone de classe `transaction`, coordinateurs dans trois lieux (le troisième est le témoin). Chaque pod est lancé avec le `-fdb-datacenter-id` de sa région et `-fdb-retry-budget` plus long qu'une bascule (60 s en labo ; laissés par défaut, `-backup-cut-margin` est alors relevé au budget + 10 s, soit 70 s, et `-http-write-timeout` à `-http-read-timeout` + 3 × le budget, soit 4 min ; donnés explicitement plus bas, refus au démarrage). Région active : `fdbcli --exec 'status json'`, `cluster.active_primary_dc` ; retard de l'autre région : `cluster.datacenter_lag`.
- Perte du DC actif, satellite vivant : bascule automatique, rien à faire (labo : écritures et lectures fortes reprises en 5 à 6 s, parfois 29 s, 0 écriture acquittée perdue).
- Retour de l'ancien DC : la rebascule est automatique si sa priorité est la plus haute. Elle est restée bloquée 3 fois sur 10 en labo (log router figé, `NoPrimaryPeekLocationForLR` dans les traces FDB) : redémarrer le processus qui porte le log router de ce DC l'a débloquée. Cause non comprise (FDB 7.4.8).
- Perte de toute la région active (DC et satellite), ou du DC actif sans satellite : pas de bascule automatique. Reprise manuelle `fdbcli --exec 'force_recovery_with_data_loss <dcid>'` vers l'autre région : les écritures que celle-ci n'avait pas reçues sont perdues (RPO > 0, non chiffré avec un vrai WAN).
- Ne jamais activer `causal_read_risky` ni `use_grv_cache` sur ces pods.

### MREC : réplication entre régions

- Chaque région est un déploiement à part (`-region`, `-peer-regions r=url,...`, même `-region-secret-file` partout ; horloges NTP). Il faut des pods worker dans chaque région : ce sont eux qui expédient.
- Mise à jour : l'API entre régions signe en `dynafdb-region-v2` depuis la revue du 22/12/2026, et une région v2 refuse v1 (403), une région v1 refuse v2 ; une région v2 d'avant les ID de table reçoit 400 sur delete-replica et update-table. Mettre à jour toutes les régions d'un groupe ensemble : entre deux versions, chaque appel entre régions (plan de contrôle, `mrec-apply`, `mrec-link`, `mrec-dump`) est refusé et réessayé, rien n'est répliqué ; une création de réplica finit `CREATION_FAILED` après 10 min ; une suppression de réplica le retire du groupe localement mais laisse sa table dans l'autre région, à supprimer à la main. Chaque requête entre régions coûte un commit FDB de plus dans la région qui la reçoit (nonce noté 10 min).
- Retard : `dynafdb_replication_pending_records{destination}` et `dynafdb_replication_pending_age_seconds{destination}` dans la région qui expédie, `dynafdb_replication_latency_seconds{source,destination}` dans celle qui reçoit, échecs `dynafdb_replication_ship_errors_total`.
- Région injoignable : sa boîte d'envoi grossit dans les autres régions, sans limite ni sortie automatique du groupe ; elle rattrape seule à son retour (labo : convergence en moins d'une seconde après 20 s de coupure). Au-delà de `-mrec-tombstone-horizon` (24 h) de coupure, une suppression pas encore expédiée peut être ramassée et l'item ressusciter chez la région en retard. Piste, non vérifiée : retirer le réplica (`UpdateTable` `ReplicaUpdates` `Delete`) avant cet horizon et le recréer à son retour (nouvelle copie) ; attention, un réplica retiré alors qu'il n'avait expédié ses versions qu'à une partie des régions laisse ces régions différentes sur les clés concernées jusqu'à la prochaine écriture (pas d'anti-entropie, `internal/mrec/doc.go`).
- Non synchronisés entre régions : GSI, capacité, réglage TTL (à faire dans chaque région) ; attributs `aws:rep:*` des tables 2017 absents.
- Réplica `CREATION_FAILED` : en sortir par `ReplicaUpdates` `Delete` puis `Create` (nouvelle copie) ; un `Update` de ce réplica est refusé (`ValidationException` « … is CREATION_FAILED: delete it, then create it again »). À l'échec, la région créatrice pousse l'état aux autres régions, au mieux : une région qui ne tenait qu'une épingle pour cette création retire alors son lien. Si cet envoi se perd, elle ne l'apprend qu'au prochain envoi d'état ou à la réponse NotMember de la cible : d'ici là sa boîte d'envoi grossit si la cible est injoignable. Une nouvelle création reprend une table du même groupe laissée dans la région par la tentative échouée, items compris (limite connue, `internal/mrec/doc.go`).
