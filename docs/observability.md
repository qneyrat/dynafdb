# Observabilité

Métriques Prometheus, état FoundationDB, traces OTLP et logs de dynafdb, avec les alertes recommandées et leur runbook. Le détail des séries est dans `internal/obs/doc.go`, le déploiement dans [ops.md](ops.md).

État au 2026-12-21 : tout est testé dans le conteneur de dev (3 processus FDB) et contre un serveur lancé avec `scripts/dev-serve`. Aucun Prometheus, Grafana ni collecteur OpenTelemetry réel n'a tourné contre dynafdb : le tableau de bord et les règles n'ont pas été chargés, et les seuils sont des points de départ.

## Ce que chaque processus expose

Port d'admin `-admin-listen` (`127.0.0.1:9100` par défaut : sans authentification, il n'écoute qu'en local ; `:9100` pour toutes les interfaces, comme le fait le chart Helm ; vide pour le couper) :

| Chemin | Réponse |
|---|---|
| `/metrics` | exposition Prometheus (registre propre au processus) |
| `/healthz` | 200 tant que le processus tourne (liveness) |
| `/readyz` | 200 si FDB répond et le catalogue se lit (une transaction, 2 s max, résultat gardé 1 s) ; 503 avec la raison sinon, et pendant l'arrêt (`draining`) |
| `/debug/pprof/` | avec `-admin-pprof` seulement : profils Go (`go tool pprof http://pod:9100/debug/pprof/profile`, avec `-admin-listen=:9100`) ; sauf `/debug/pprof/cmdline` (404 : la ligne de commande peut porter des secrets) |

Si le port est pris, le serveur logue `admin listener disabled` en erreur et continue à servir l'API.

Autres options : `-metrics-max-tables` (100 tables étiquetées, les autres sous `~other`), `-metrics-cell-every` (30 s : status json, jobs, retards TTL et purge ; 0 coupe), `-otlp-endpoint` (traces, coupées par défaut), `-otlp-sample-ratio`, `-log-format text|json`.

`dynafdbctl status --json` affiche le même résumé du status json FDB que les métriques, plus les tables de la cellule ; `--raw` ajoute le document complet.

## Tableau de bord

`deploy/grafana/dynafdb.json` (variables `datasource` et `job`) : état du cluster FDB, requêtes et erreurs par opération, p99, capacité RCU/WCU par table, throttling, conflits et retries FDB, latence et taille des commits, jobs, retards TTL et purge, processus Go.

## Alertes

Règles dans `deploy/prometheus/dynafdb-alerts.yml`. Les jauges de cellule sont publiées par chaque processus : les règles prennent `max()` ou `min()`.

### DynafdbFDBUnavailable

`dynafdb_fdb_database_available` à 0 : FDB ne sert plus. Toutes les requêtes finissent en 503 après le budget de retry (10 s). `dynafdbctl status --json` (champ `fdb.messages`), puis `fdbcli --exec status details` : coordinateurs joignables, processus manquants, recovery. Voir aussi le runbook « FoundationDB indisponible » d'[ops.md](ops.md).

### DynafdbFDBStatusUnreadable

Aucun processus ne lit `\xff\xff/status/json` depuis 5 min (ou la dernière lecture a plus de 3 min). Soit FDB est injoignable (voir l'alerte précédente), soit le cluster controller est surchargé. Vérifier `-metrics-cell-every` (0 coupe le poller).

### DynafdbFDBRecovering

`dynafdb_fdb_recovery_state` n'est pas `fully_recovered` depuis 5 min. Une recovery de quelques secondes est normale (redémarrage d'un processus transactionnel). Au-delà : `fdbcli --exec status` pour l'étape, processus log ou proxy qui redémarrent en boucle, disques pleins.

### DynafdbFDBFaultToleranceLost

Plus aucune zone ne peut tomber sans perte de données. Remplacer le processus ou la machine perdue, vérifier que la redistribution avance (`dynafdb_fdb_moving_data_bytes`). Ne s'applique pas à une base `single` (le dev).

### DynafdbFDBRatekeeperLimiting

Le ratekeeper bride les transactions pour une autre raison que la charge (`reason` : `storage_server_write_queue_size`, `log_server_write_queue`, `storage_server_durability_lag`...). Latences en hausse, puis 503. Ajouter des processus storage ou log, ou réduire la charge (jobs de fond : backfill de GSI, TTL).

### DynafdbFDBDiskLow

Un processus FDB a moins de 15 % de disque libre. FDB refuse les écritures sous son seuil d'espace de fonctionnement. Agrandir les volumes ou ajouter des processus storage ; une `DeleteTable` libère l'espace en arrière-plan (`ClearRange`).

### DynafdbFDBBackupStale

Aucune sauvegarde restaurable du cluster entier ne tourne (`dynafdb_fdb_backup_restorable` à 0), ou la plus récente s'arrête à plus de 15 min (`dynafdb_fdb_backup_restorable_age_seconds`). Perdre le cluster maintenant perdrait ces écritures. `fdbbackup status` dans un pod FDB : agents absents ou en pause, erreurs d'accès au stockage objet (clé, bucket, CA), première copie pas finie. Côté Kubernetes : le `FoundationDBBackup` et le déploiement `<cluster>-backup-agents`.

Ne pas se fier à `last_restorable_seconds_behind` de `status json` : il garde sa dernière valeur quand les agents sont morts. La métrique y ajoute l'âge de ce rapport.

### DynafdbNotReady

Un pod répond 503 sur `/readyz` depuis 2 min. Le texte de la réponse donne la raison : délai dépassé (FDB injoignable depuis ce pod : réseau, fichier cluster périmé), erreur du catalogue, ou `draining` (arrêt en cours qui ne finit pas). Si tous les pods sont concernés, voir DynafdbFDBUnavailable : le Service n'a alors plus d'endpoint et les clients voient des erreurs de connexion plutôt que des 503.

### DynafdbServerErrors

Plus de 1 % de 5xx. Le tableau « 5xx » sépare 500 `InternalServerError` (bug ou panne : chercher `msg="internal error"` dans les logs, le champ `err` porte la cause) et 503 `ServiceUnavailable` (budget de retry FDB épuisé, alerte suivante).

### DynafdbRetryBudgetSpent

Des requêtes épuisent leur budget de retry FDB (`-fdb-retry-budget`, 10 s) et répondent 503. Les SDK réessaient, mais c'est le signe d'un item très écrit (plus de 100 écritures/s sur une même clé, limite connue de FDB) ou d'un cluster saturé. Regarder `dynafdb_fdb_conflicts_total` et la table la plus écrite (`dynafdb_consumed_capacity_units_total`), et les traces : un span `fdb.transaction` avec beaucoup de `fdb.retries` désigne la requête.

### DynafdbHighConflictRatio

Plus d'un conflit pour cinq commits pendant 15 min. Même cause que la précédente avant qu'elle ne produise des 503 : contention sur des clés chaudes. Côté client, répartir les écritures ; côté serveur, rien à régler pour l'instant (P4, risque « items très écrits » du plan).

### DynafdbHighLatency

p99 au-dessus de 500 ms pour une opération d'item. Croiser avec la latence de commit (`dynafdb_fdb_commit_duration_seconds`), la sonde FDB (`dynafdb_fdb_latency_probe_seconds`), le ratekeeper et le GC Go (tableau « Process »). `/debug/pprof/profile` sur le pod concerné.

### DynafdbJobFailed

Un job est `FAILED` (5 pas en échec d'affilée sur une tâche, `MaxFailures` du handler : erreur du handler, erreur FDB non réessayée ou budget de retry épuisé). `dynafdbctl jobs list`, puis `dynafdbctl jobs show <id>` pour l'erreur de la tâche, et le runbook du type de job dans [ops.md](ops.md) (`jobs retry` une fois la cause corrigée).

### DynafdbJobStuck

Un job attend depuis plus d'une heure. Pas de worker (`-roles worker`), workers saturés (`dynafdb_job_tasks_running` à `-worker-concurrency`), ou tâche qui perd son bail en boucle (`dynafdb_job_steps_total{result="lease_lost"}`). Un backfill de GSI sur une grosse table peut légitimement durer : comparer avec `dynafdb_job_steps_total` qui doit avancer.

### DynafdbNoWorker

Aucun balayage TTL n'a fini depuis 10 min alors qu'il est planifié chaque minute : aucun worker ne tourne, ou tous sont bloqués. Les jobs périodiques ne sont enfilés que par les workers. Vérifier les pods `-roles worker` et leurs logs (`jobs: task`, `jobs: schedule`).

### DynafdbTTLBacklog

Des items expirés attendent plus de 15 min leur suppression (`dynafdb_ttl_backlog_seconds` : il y a combien de temps a expiré le plus ancien item dû). Normalement sous la période du balayage (1 min). Cause probable : pas assez de workers pour le volume d'expirations, ou un balayage en échec (DynafdbJobFailed sur `ttl.sweep`). DynamoDB ne garantit pas de délai non plus, mais ici le retard grandit sans limite si rien ne change.

### DynafdbStreamPurgeBacklog

Des enregistrements de stream ont dépassé la rétention de 24 h de plus de 10 min : la purge (`streams.purge`, chaque minute) ne suit pas ou ne tourne pas. Pas de perte de données, mais de l'espace consommé et des lecteurs qui voient des enregistrements trop vieux. Même diagnostic que pour les jobs.

### DynafdbThrottling

Des requêtes sont refusées en `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded`, ou `TransactionCanceledException` pour cause de capacité. Les items de batch renvoyés dans `Unprocessed*` n'y sont pas : `dynafdb_throttle_decisions_total{decision="refused"}` compte aussi ces refus (un par table refusée et par requête, pas par item). C'est le fonctionnement voulu en mode provisionné si le client dépasse sa capacité ; à comparer avec la capacité consommée de la table.

## Traces

Avec `-otlp-endpoint http://collecteur:4318`, chaque requête donne un span serveur `DynamoDB.<Opération>` (parent : l'en-tête W3C `traceparent` du client s'il y en a un), avec la table, l'index, le request ID, le statut, la capacité consommée et le type d'erreur. Chaque boucle de transaction FDB est un span enfant (`fdb.transaction` ou `fdb.read`) avec ses tentatives et retries ; chaque retry est un événement `fdb.retry` (code FDB) du span de la requête. Seuls les 5xx marquent le span en erreur. Export OTLP/HTTP en JSON par lots, file de 4 096 spans : au-delà, ils sont perdus et comptés dans le tracer.

L'exporteur est écrit avec la bibliothèque standard (`internal/obs/otlp`) : le SDK OpenTelemetry v1.47+ demande Go 1.26 et son exporteur v1.46 tire gRPC (environ 18 Mo de binaire). Son JSON est relu sans erreur par le décodeur du collecteur (`pdata` v1.61.0), mais aucun collecteur réel n'a reçu ces traces.

## Logs

Une ligne `request` par requête en debug (`request_id`, `op`, `status`, `duration`, `remote`, `error`), en erreur pour les 5xx ; une ligne `internal error` en erreur avec la cause (`err`) pour chaque 500 ; `retry budget spent` en warning avant un 503. `-log-format json` pour une collecte structurée.
