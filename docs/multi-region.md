# Laboratoire multi-région FoundationDB (P6, base des global tables MRSC)

Agent `mrlab`, 22/12/2026, FDB 7.4.8 dans le conteneur `dynafdb-dev`. But : savoir ce que la configuration multi-région de FDB donne vraiment, avant d'implémenter les global tables MRSC (plan §6). Rien n'a été changé dans le moteur dynafdb.

Livrables : `scripts/dev-mr` (cluster jetable), `test/multiregion` (expériences rejouables, `MR_LAB=1` ou `all`), ce document, la décision D17 dans [00-decisions.md](00-decisions.md).

Toutes les latences sont mesurées sur **un seul hôte, en boucle locale** : neuf `fdbserver` sur 127.0.0.1 dans un conteneur à 6 CPU partagé avec le cluster de dev et les autres agents. Il n'y a pas d'émulation WAN : le noyau du conteneur n'a pas `netem` (`CONFIG_NET_SCH_NETEM is not set` dans `/proc/config.gz`), le conteneur n'a pas `CAP_NET_ADMIN` ni `tc`, et toucher au réseau de l'hôte est exclu. L'effet d'un vrai WAN est estimé plus bas en comptant les allers-retours.

## Sources

- `documentation/sphinx/source/configuration.rst` de la branche `release-7.4` (section « Configuring regions », lue en entier) : forme du JSON `regions`, `satellite_redundancy_mode`, `usable_regions`, procédure de migration, `force_recovery_with_data_loss`, `datacenter_version_difference`, `\xff/primaryDatacenter`, choix des coordinateurs. Sa section « Known limitations » : au plus deux régions ; `two_satellite_fast` ne cache plus la latence au-delà de 4 logs satellites. La page `known-limitations.rst` ne parle pas des régions.
- Code 7.4 lu pour expliquer une mesure : `fdbserver/worker.actor.cpp` (`monitorLeaderWithDelayedCandidacy`), `fdbserver/TagPartitionedLogSystem.actor.cpp` (`trackRejoins`), `fdbclient/ServerKnobs.cpp`.
- Bindings Go (version du `go.mod`) : `DatabaseOptions.SetDatacenterId(string)` (option 22, `datacenter_id` ; la doc l'écrit `datacenter-id`), `SetMachineId`, `TransactionOptions.SetReadSystemKeys`, `SetUseGrvCache`, `SetCausalReadRisky`.

## Topologie du labo (`scripts/dev-mr`)

```
région A (primaire, priorité 1)        région B (distante, priorité 0)
  dc1   +0 storage                       dc2   +10 storage
        +1 transaction                         +11 transaction
        +2 stateless (coordinateur)            +12 stateless (coordinateur)
  dc1s  +5 transaction (satellite)       dc2s  +15 transaction (satellite)
                    dc3  +19 coordinateur seul (témoin, hors régions)
```

Ports à partir de `MR_BASE` (4720), données sous `MR_DIR` (`/tmp/mrlab-fdb`), moteur `memory`, `--memory 1GiB --storage-memory 128MiB --cache-memory 64MiB` par processus (environ 190 à 250 Mo de RSS chacun, 1,9 Go pour les neuf). Chaque processus a son `--locality-dcid`, `--locality-machineid`, `--locality-zoneid`. Redondance `single`, `logs=1`, `remote_logs=1`, `log_routers=1`, `satellite_redundancy_mode=one_satellite_single`, `usable_regions=2`. Le script refuse de toucher au cluster partagé : chaque `fdbcli` reçoit `-C` avec le fichier du labo, les processus s'arrêtent par fichier pid, le test Go refuse un fichier cluster hors de `/tmp`.

```sh
scripts/dev-mr start [-mode mr|nosat|single] [-sat-class C] [-storage-class C] [-knobs '...']   # ~95 s
scripts/dev-mr status | kill-dc dc1 [dc1s] | restore-dc dc1 | bounce 2 | regions 1 0 | configure 'usable_regions=1' | cli '...' | json
scripts/dev-mr stop      # tue tout, efface /tmp/mrlab-fdb
```

Sur l'hôte le script se relance dans le conteneur (`container exec ... /src/scripts/dev-mr`) ; dans le conteneur il agit directement, ce qui permet au test Go de tuer et relancer des DC.

`-layout compact` (ajouté par la vérification de fin de P6, pour tenir dans 5 ports) : un seul processus de classe `unset` par DC, dc1 `+0`, dc1s `+1`, dc2 `+2`, dc2s `+3`, dc3 `+4`, coordinateurs `+0`, `+2`, `+4` ; les rôles d'un DC partagent un processus, ce n'est donc pas la topologie des mesures ci-dessous. Le log router de dc1 est alors sur `+0` (`mrsc_scenario.py --bounce 0`). Démarrage mesuré en 92 s ; deux passes de `mrsc_scenario.py --failover` y ont donné les mêmes garanties (section « Vérification de fin de P6 » de [dev.md](dev.md)).

Écarts mesurés avec la procédure de la doc :

- un cluster neuf ne termine pas sa première récupération si un des trois coordinateurs est absent (reste en `locking_coordinated_state`) : le coordinateur de dc2 démarre avec dc1 ;
- `fileconfigure` des régions avec dc2 en priorité −1 est refusé (« Not enough processes exist to support the specified configuration ») tant que les processus de dc2 et dc2s n'existent pas, alors que la doc dit de les ajouter après. Base vide : sans conséquence ;
- `configure usable_regions=2` est refusé tant que les données de dc1 ne sont pas `healthy` ;
- `fdbcli` sort avec le code 0 sur ces refus : le script cherche « Configuration changed » ou « Database created » dans la sortie ;
- `remote_logs` et `log_routers` ne sont pas dans la syntaxe de `configure` : ils passent par `fileconfigure` (clés de `status json`).

## Lancer les expériences

```sh
container exec -i -w /src -e MR_LAB=1 \
    -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod -e GOFLAGS=-buildvcs=false \
    dynafdb-dev go test -v -count=1 -timeout 60m ./test/multiregion/
```

`MR_LAB=1` : `TestReadLocality` (1) et `TestPrimaryFailover` (3 et 4), environ 5 min. `MR_LAB=all` ajoute `TestCommitLatency` (2, 6), `TestPrimaryRegionLoss`, `TestNoSatelliteFailover` (6), `TestRemoteRegionLoss` (5) et `TestForcedRecoveryLoss` (vérifie que le registre des écritures voit des pertes). Ces tests ont passé un par un (sans `-race`), jamais en une seule commande ; `MR_LAB=1` a passé sous `-race`. `MR_WRITERS` (8) fixe le nombre d'écrivains des tests à pertes, `MR_SWITCHBACK_WAIT` (150 s) l'attente avant la remédiation de `TestPrimaryFailover`. `MR_SAT_CLASS`, `MR_STORAGE_CLASS`, `MR_KNOBS` passent les options de `dev-mr start` ; `MR_LAB_KEEP=1` laisse le cluster en place. Chaque test démarre son propre cluster et l'arrête.

Méthode :

- **où vont les lectures** : différence des compteurs `total_queries` des rôles storage de `status json` (lu par la clé spéciale `\xff\xff/status/json`), groupés par `dcid`, avant et après 3 000 lectures (une transaction chacune) ; les compteurs viennent de l'événement `StorageMetrics` (toutes les 5 s), on attend 6 s avant et après. Bruit : une centaine de requêtes par lot (status, data distribution) ;
- **où vont les GRV** : il n'y a pas de compteur par proxy GRV dans `status json` ; on lit l'emplacement des rôles `grv_proxy` ;
- **deux clients « DC » dans un processus** : `fdb.OpenDatabase` met en cache le handle par chemin de fichier cluster et `datacenter_id` est une option de base, donc chaque client est ouvert par `fdb.OpenWithConnectionString` ;
- **pertes** : un écrivain séquentiel écrit `mrlab/seq/%08d` pour i = 0, 1, 2…, chaque tentative dans sa transaction avec un timeout de 1 s, un échec est réessayé sur la même clé (écriture aveugle, idempotente). Les écritures 0..n−1 sont exactement les acquittées ; après la bascule on relit tout et on compte celles qui manquent. Un lecteur fait en boucle une lecture fortement cohérente (GRV + get, timeout 1 s). Indisponibilité = plus grand écart entre deux succès consécutifs.

## Résultats

### (1) GRV et lectures selon `datacenter_id`

Rôles, cluster sain, dc1 actif : `grv_proxy`, `commit_proxy`, `resolver`, `master` dans dc1 seulement ; logs dans dc1, dc1s et dc2 (logs distants) ; `router` dans dc1 et dc2 (status json ne dit pas de quelle génération) ; storage dans dc1 et dc2.

| client | requêtes storage dc1 | dc2 | part dc2 | GRV p50 / p99 | GRV + get p50 / p99 |
|---|---|---|---|---|---|
| sans `datacenter_id` | +1 640 | +1 496 | 47,7 % | 0,27 / 0,40 ms | 0,37 / 0,56 ms |
| `dc1` | +3 139 | +0 | 0 % | 0,28 / 0,45 ms | 0,39 / 0,63 ms |
| `dc2` | +93 | +3 002 | 97,0 % | 0,28 / 0,58 ms | 0,40 / 0,80 ms |

- Avec `datacenter_id`, un client lit dans son DC (les ~90 requêtes dc1 du client dc2 sont de l'ordre du bruit). Sans, la répartition se fait à l'estimation de latence : sur une boucle locale les deux régions se valent et la moitié des lectures part « en face ». La doc annonce « about 5% » à distance réelle (non vérifié ici, pas de WAN) : de toute façon un pod sans l'option envoie une partie de ses lectures de l'autre côté de l'océan.
- Les GRV vont toujours aux proxies GRV de la région active, quel que soit le client.

Linéarisabilité, 1 000 tours chacun (écriture committée, puis nouvelle transaction de lecture dans l'autre client) :

| scénario | lectures périmées | commit p50 / p99 | lecture p50 / p99 |
|---|---|---|---|
| écrit dc1, lit dc2 | 0 | 1,73 / 3,90 ms | 3,50 / 6,47 ms |
| écrit dc2, lit dc1 | 0 | 1,47 / 3,90 ms | 0,32 / 0,47 ms |
| écrit dc1, lit dc1 à la version du commit | 0 | 1,55 / 4,49 ms | 0,09 / 0,17 ms |
| écrit dc1, lit dc2 à la version du commit | 0 | 1,83 / 3,80 ms | 3,42 / 6,30 ms |

- Une lecture depuis la région distante est linéarisable : sa version vient du GRV de la région active (donc ≥ au commit), et le storage de dc2 **attend** d'avoir appliqué cette version avant de répondre (aucune erreur `future_version`, aucun retry sur 2 000 lectures). Le prix est l'attente de réplication : +3,2 ms en boucle locale (log router de dc2, puis logs distants, puis storage).
- Une écriture faite par un client de dc2 part aux commit proxies de dc1 : FDB relaie lui-même les écritures vers la région active, dynafdb n'a rien à relayer.
- Piège mesuré : un handle de base qui n'a encore jamais obtenu de version par un GRV refuse **toute** lecture faite avec `SetReadVersion` par `1007 transaction_too_old` (500 sur 500, réessais compris), quelle que soit la version ; après un seul GRV, les mêmes lectures passent. À retenir si dynafdb sert un jour des lectures à une version mise en cache : faire un GRV à l'ouverture du handle.

### (2) Latence de commit et délai de réplication

`TestCommitLatency`, 2 000 commits séquentiels (une clé de 100 octets) et 2 000 GRV par mode, puis 500 lectures à la version du commit dans chaque région (ordre alterné) et 500 commits depuis un client `dc2`. Trois passes pour `mr` (dont celle de `TestReadLocality`), deux pour `nosat`, une pour `single` ; le bruit du conteneur partagé est du même ordre que les écarts.

| mode | commit p50 / p99 | GRV p50 | lecture à la version, storage dc1 / dc2 (p50) | commit depuis dc2 p50 |
|---|---|---|---|---|
| `single` (dc1 seul, pas de régions) | 0,81 / 2,37 ms | 0,22 ms | — | — |
| `nosat` (deux régions, sans satellite) | 0,80 à 0,97 / 1,89 à 2,76 ms | 0,21 à 0,22 ms | 0,15 / 3,19 ms | 1,23 ms |
| `mr` (deux régions, un satellite par région) | 1,00 à 1,55 / 2,27 à 4,49 ms | 0,23 à 0,28 ms | 0,09 à 0,16 / 3,26 à 3,42 ms | 1,24 ms |

- Le satellite ajoute un aller-retour synchrone par commit (le log satellite doit rendre la mutation durable) : +0,2 à 0,6 ms en p50 sur la boucle locale. Ajouter la région distante seule ne change rien au commit (`nosat` ≈ `single`) : elle est asynchrone.
- Délai de réplication vers le storage distant : 3,2 à 3,4 ms en p50 (6,3 ms en p99) avec ou sans satellite ; `datacenter_lag` de `status json` donne 4 500 à 8 100 versions (4,5 à 8 ms) sous la charge du test.
- Un commit depuis le client `dc2` coûte autant qu'un commit depuis dc1 ici : il n'y a pas de WAN.

### (3) Perte du DC primaire (dc1 tué, satellite dc1s vivant)

Onze passes (dont deux sous `-race`), écrivain et lecteur dans un client `dc2`. Dans toutes : **bascule automatique vers dc2, aucune écriture acquittée perdue** (6 800 à 32 100 écritures acquittées vérifiées par passe), quelques écritures committées sans acquittement (timeouts pendant le commit, 5 à 22 par passe : d'où D11). Erreurs vues par le client : uniquement `1031 transaction_timed_out` (timeout de 1 s de l'écrivain), jamais `1021`.

| classes des processus | écritures : plus grand trou | lectures : plus grand trou |
|---|---|---|
| satellites `log`, storage `storage` (2 passes) | 34,3 s, 34,8 s | 34,8 s |
| satellites `transaction`, storage `storage` (8 passes) | 4,0 à 5,3 s | 19,5 à 34,9 s |
| idem + `--knob_min_delay_cc_worst_fit_candidacy_seconds 1 --knob_max_delay_cc_worst_fit_candidacy_seconds 2` | 5,2 s | 9,3 s |

Pourquoi, d'après les traces et le code 7.4 :

- à 3 s, le contrôleur de cluster est réélu dans dc2 ; le master de dc2 doit ensuite verrouiller les logs de l'ancienne génération et attendre qu'ils le « rejoignent » (`trackRejoins`) ;
- un processus dont la classe est la pire pour le rôle de contrôleur (`storage`, `log`) surveille le leader par `monitorLeaderWithDelayedCandidacy` : il **ignore un leader qui n'est pas dans le DC préféré** (fitness ≠ Primary/Preferred/Unknown) et ne le découvre qu'à l'expiration d'un délai tiré entre 10 et 30 s (`MIN/MAX_DELAY_CC_WORST_FIT_CANDIDACY_SECONDS`). Après une bascule, le leader est justement hors du DC préféré ;
- satellite de classe `log` : la récupération attend ce satellite ; les traces montrent `accepting_commits` 22,5 et 30,4 s après le coup (deux relevés à la main), le client a vu 34 s sans écriture acquittée (il lui faut ensuite trouver les nouveaux proxies, et chaque tentative attend son timeout de 1 s). De classe `transaction` : il voit le nouveau leader à 3,2 s et les commits reprennent à 5,3 s ;
- les storage de dc2 (classe `storage`) apprennent la nouvelle génération 19 à 33 s après : les commits passent, mais une lecture à une version récente attend ce storage. Les knobs réduisent ce délai (9 s).

Ce que coûterait la bascule à un client dynafdb (déduit, aucun serveur dynafdb n'a tourné sur le labo) : avec le budget de retry actuel (10 s, `-fdb-retry-budget`), une requête qui tombe dans le trou reçoit un 503 (réessayé par les SDK) ; les transactions de 5 s expirent en `transaction_timed_out`, ce qui est traité comme « peut-être committé » (marqueurs D11).

### (4) Retour de dc1 et rebascule

Rebascule automatique vers dc1 une fois qu'il a rattrapé, dans 7 des 10 passes où elle a été observée : 10,5 à 14,4 s après son redémarrage (34 s dans une passe avec satellites `log`), avec un trou de 1,05 à 1,07 s pour les écritures (20 s dans la passe à 34 s) et 3,0 à 4,0 s pour les lectures. Aucune écriture acquittée perdue (jusqu'à 169 000 vérifiées en fin de passe).

**Trois passes sur dix sont restées bloquées** (satellites `transaction`, avec ou sans knobs) : dc1 ne rattrape jamais, `datacenter_lag` croît d'une seconde par seconde (335 s au bout de 217 s d'attente), récupération figée en `all_logs_recruited`. Signature : un `LogRouterMetrics` du DC qui revient reste sur un log d'une ancienne génération (`PrimaryPeekLocation` = ID d'un log d'une époque passée, `FetchedVersions=0`), précédé de `NoPrimaryPeekLocationForLR` et `LogRouterSlowPeek`. Redémarrer le processus qui porte ces log routers (dc1, `+2`) a débloqué la troisième passe : dc1 actif 266,8 s après son redémarrage, la relance du processus ayant été faite entre 217 et 249 s (trou d'écriture 1,6 s, aucune perte). `TestPrimaryFailover` est écrit pour le faire seul (au bout de 150 s, `MR_SWITCHBACK_WAIT` pour raccourcir, ligne `REMEDIATION`), mais cette branche n'a jamais relancé de processus en test : dans la passe où on l'a forcée, la rebascule a eu lieu avant que des log routers apparaissent dans dc1. La commande `dev-mr bounce` elle-même a été vérifiée à part sur un cluster sain. Cause non identifiée (bogue FDB probable, non signalé) : c'est le principal point à suivre avant la production.

### (5) Perte de la région distante seule (dc2 et dc2s tués)

Deux passes, écrivain dans un client `dc1` :

- la région active continue d'écrire, mais la perte des logs distants déclenche une récupération (génération +2) : un trou de 2,05 s puis 1,04 s pour les écritures, ensuite des commits normaux (p50 1,13 à 1,16 ms, 14 400 écritures en 15 s) ;
- un client `dc2` (pod resté vivant dans la région morte, par exemple) lit encore : sa lecture passe au storage de dc1 (8 ms, sans retry) ;
- au retour de dc2 : rattrapage (`datacenter_lag` < 1 s de versions et données saines) 10,8 et 11,8 s après le redémarrage ; trou d'écriture 15 et 111 ms ; un lecteur fortement cohérent dans `dc2` pendant le rattrapage a eu un seul trou de 1,0 s (un timeout), sans `future_version` ;
- aucune écriture acquittée perdue (33 400 et 35 800 vérifiées) ; un `1021 commit_unknown_result` vu par l'écrivain dans la seconde passe. La doc prévient que les logs de la région active gardent tout ce que dc2 n'a pas reçu, et que le débit d'écriture tombe à environ un tiers pendant ce temps (non mesuré : un seul écrivain séquentiel). Au-delà d'une panne longue, il faut retirer dc2 à la main (priorité négative puis `usable_regions=1`).

### (6) Sans satellite (`-mode nosat`)

- Latence : voir (2), le commit retrouve le coût d'une seule région.
- Perte de dc1 : **pas de bascule automatique** en 60 s (4 passes : deux avec un écrivain, deux avec huit). Tous les logs de la génération active sont dans dc1 : FDB ne peut pas prouver que dc2 a tout reçu. `force_recovery_with_data_loss dc2` rend la base disponible 9,9 à 17,1 s après la commande. Trou d'écriture total : 71,5 s, imposé par l'attente de 60 s du test (en production : le temps qu'un opérateur décide).
- Pertes observées : 0 écriture acquittée perdue, pour 4 000 à 28 400 acquittées avant le coup, sur ces 4 passes. Ce zéro n'est pas expliqué : à 5 800 écritures/s (8 écrivains) et 3 à 8 ms de retard du storage distant, on attendait 20 à 45 pertes par coup. Hypothèse non mesurée : le log router de dc2 suit le log de dc1 de bien plus près que le storage (le délai mesuré en (2) inclut l'application par le storage). La doc dit la perte possible par construction (« This will discard the portion of the mutation log which did not make it across the WAN »).
- Le détecteur de pertes, lui, marche (`TestForcedRecoveryLoss`, une passe) : dc2 tué d'abord, 5 s d'écritures dans dc1 seul, puis dc1 tué, dc2 relancé et forcé : les 29 269 écritures acquittées entre les deux coups sont toutes perdues, plus 56 acquittées juste avant la mort de dc2 (environ 10 ms d'écritures, l'ordre de grandeur du retard mesuré). RPO mesuré dans ce scénario : tout ce que la région distante n'avait pas reçu.

### Perte de toute la région active (dc1 et dc1s tués ensemble)

Trois passes (`TestPrimaryRegionLoss` : une avec un écrivain, deux avec huit) :

- pas de bascule automatique en 60 s : le satellite qui aurait permis de rattraper est mort avec le DC ; `force_recovery_with_data_loss dc2` : base disponible 9,0 à 17,4 s après la commande ;
- 0 écriture acquittée perdue sur 3 500 à 29 000 acquittées avant le coup (même réserve qu'en (6) : zéro observé, non expliqué ; RPO > 0 d'après la doc FDB et `TestForcedRecoveryLoss`) ;
- la récupération forcée laisse elle-même la configuration que la doc demande de poser ensuite (`usable_regions=1`, dc1 en priorité −1) ; refaire ces deux étapes à la main échoue tant que dc1 n'a pas de processus (« Not enough processes exist to support the specified configuration ») ;
- retour de dc1 (procédure mesurée) : `restore-dc dc1 dc1s`, `configure usable_regions=2` (accepté en 0,2 s), puis priorité 1 pour dc1 : `fdbcli` refuse jusqu'à ce que dc1 ait une copie complète, accepté au bout de 44 s pour 80 000 à 110 000 clés (deux passes ; la première passe s'est arrêtée sur l'étape refusée ci-dessus) ; dc1 redevient actif 4,1 à 4,7 s plus tard, 71 à 81 s après son redémarrage, avec un trou d'écriture de 0,26 à 0,30 s ; aucune écriture acquittée perdue pendant le retour (194 000 vérifiées).

## Estimation avec un vrai WAN

Allers-retours synchrones par opération, d'après les rôles mesurés (proxies, resolver et logs primaires dans le DC actif, satellite dans un autre DC de la même région, storage local au client grâce à `datacenter_id`). Notations (ordres de grandeur supposés, pas mesurés) : `r` = RTT intra-DC (~0,1 à 0,3 ms), `s` = RTT DC actif ↔ satellite (même région, 1 à 2 ms), `W` = RTT entre régions (60 à 150 ms selon la paire), `L` = délai de réplication vers la région distante (≈ W/2 + regroupements ; 3,2 ms mesurés en local).

| opération | client dans la région active | client dans l'autre région |
|---|---|---|
| GRV (lecture fortement cohérente, début de transaction) | r | **W** |
| lecture d'une clé après le GRV | r | r, plus l'attente de la version si elle est plus récente que ce que le storage local a appliqué (jusqu'à ≈ L) |
| commit | r + max(r, s) | **W** + max(r, s) |
| écriture dynafdb typique (GRV + lectures + commit) | ≈ 2r + s | ≈ 2W + s |

- Le satellite coûte un aller-retour `s` par commit, pas plus ; sans satellite, le commit ne paie que `r`.
- Dans la région distante, une lecture fortement cohérente coûte un aller-retour WAN (le GRV), une écriture deux. Le cache de version de lecture (`SetUseGrvCache`, ou une version gardée par le pod) supprime le GRV mais donne une lecture périmée : utilisable pour `ConsistentRead=false`, jamais pour une lecture forte, une condition ou une transaction.

## Ce que FDB donne, comparé à DynamoDB MRSC

| | DynamoDB MRSC (doc AWS, non vérifié) | cellule FDB multi-région |
|---|---|---|
| régions | 3 régions, ou 2 + un témoin | 2 régions de données au plus (limite documentée) ; un 3e lieu pour les coordinateurs (témoin) |
| écritures | acceptées dans chaque région, répliquées de façon synchrone dans une autre avant l'acquittement | une seule région active ; les autres régions écrivent par elle (le client FDB relaie, coût ≈ 2W) |
| RPO | 0 sur perte d'une région | 0 sur perte du DC primaire tant que le satellite survit (mesuré) ; sur perte de toute la région active (DC + satellite), on perd ce qui n'avait pas traversé le WAN, et il faut une action manuelle |
| lecture fortement cohérente | dans toutes les régions | dans toutes les régions (mesuré, 0 lecture périmée), au prix d'un GRV vers la région active (W) |
| bascule | automatique | automatique si le satellite survit : 4 à 5 s pour les écritures, 9 à 35 s pour les lectures selon les classes et knobs ; rebascule automatique, bloquée 3 fois sur 10 ; manuelle (`force_recovery_with_data_loss`) si le satellite meurt aussi |
| conflits concurrents entre régions | `ReplicatedWriteConflictException` (non vérifié) | pas de conflit inter-région : un seul séquenceur, conflits FDB ordinaires |

Pour approcher un RPO de 0 sur la perte d'une région entière, il faut placer le satellite dans une **autre région proche** : on paie alors un RTT inter-régions par commit, ce que fait aussi DynamoDB MRSC. Cette topologie (région A + satellite dans la région B, remote dans la région C, coordinateurs dans les trois) est la plus proche de MRSC ; elle n'a pas pu être mesurée sans WAN.

## Ce que dynafdb devra exposer

Côté client (paquet `fdbx`, flags dans `cmd/dynafdb/flags_<sujet>.go`) :

1. `-fdb-datacenter-id` → `db.Options().SetDatacenterId(dc)` juste après l'ouverture. Obligatoire dans une cellule multi-région (sans lui, la moitié des lectures part dans l'autre région en local). `fdb.OpenDatabase` met en cache le handle par fichier cluster : une valeur par processus, ce qui correspond à un pod par DC. `-fdb-machine-id` (`SetMachineId`) en option.
2. Lire la région active : `\xff/primaryDatacenter` (transaction avec `SetReadSystemKeys`, valeur = l'ID du DC en clair, mesuré : `"dc1"` puis `"dc2"` après bascule), avec un watch ; ou `cluster.active_primary_dc` de `status json`. À exposer dans `dynafdbctl status`, les métriques et `/readyz` (un pod hors région active reste prêt, mais ses écritures coûtent 2W).
3. Ne jamais utiliser `SetCausalReadRisky` ni `SetUseGrvCache` (ni une version mise en cache) pour une lecture forte, une condition, une transaction, un plan de contrôle. Une lecture `ConsistentRead=false` peut s'en servir (option à mesurer : `SetUseGrvCache` demande aussi l'option réseau `SetDisableClientBypass`) ; une version gardée par le pod et posée par `SetReadVersion` ne marche qu'après un premier GRV sur le handle (sinon `1007`, mesuré) et doit rester dans la fenêtre MVCC de 5 s.
4. Budget de retry (`-fdb-retry-budget`) plus long que la bascule si l'on veut éviter les 503 pendant une bascule (≥ 40 s pour couvrir les lectures sans réglage des knobs, ≥ 15 s avec, d'après une seule passe à 9,3 s) ; le comportement D11 sur `transaction_timed_out` est déjà le bon.
5. Le throttling multi-pod (horloge = version de lecture) et les jobs à bail devraient marcher tels quels (déduit, non mesuré : aucun dynafdb n'a tourné sur le labo), mais leurs heartbeats coûtent un GRV WAN depuis l'autre région : les workers devraient tourner dans la région active.

Côté placement et catalogue (pour l'agent qui fait le placement) :

6. Une cellule déclarée « multi-région » : liste des régions et DC (`dc1`, `dc2`, satellites), région active lue en direct (point 2), statut de la réplication : `cluster.datacenter_lag` (`seconds`, `versions`) de `status json` ; la doc parle de `datacenter_version_difference` « less than 5 million », champ absent du `status json` de 7.4.8 (vérifié sur deux captures) : alerter sur `datacenter_lag.versions` > 5 M. Une global table MRSC = une table dans une cellule multi-région ; son ARN de réplica par région est un alias de la même table.
7. Les streams : versionstamps croissants après bascule (un seul séquenceur ; déduit, non mesuré). Après un `force_recovery_with_data_loss`, des enregistrements déjà lus par un consommateur peuvent disparaître (non mesuré).

Côté déploiement FDB (opérateur, `deploy/k8s`) :

8. Satellites en classe `transaction` (pas `log`) ; storage en classe `storage` avec `MIN/MAX_DELAY_CC_WORST_FIT_CANDIDACY_SECONDS` abaissés (1/2 s mesurés, une passe). Une autre classe pour les storage (`-storage-class unset` dans `dev-mr`) n'a pas été essayée. Effet de ces knobs sur l'élection en temps normal : non étudié.
9. Coordinateurs dans trois lieux (dc1, dc2, témoin) : la perte d'une région entière garde la majorité.
10. Runbook : rebascule bloquée (signature plus haut) → redémarrer les processus des log routers du DC qui revient ; perte de toute la région active ou du DC primaire sans satellite → `force_recovery_with_data_loss <dc>` (qui pose aussi priorité négative et `usable_regions=1`), puis retour de la région (procédure mesurée plus haut).

Où en est cette liste à la fin de P6 (relu contre le code le 22/12/2026) :

- fait : 1 (`-fdb-datacenter-id`, posé sur le handle de la cellule multi-région et de la cellule de la région, `cmd/dynafdb/flags_regions.go` ; pas de `-fdb-machine-id`) ; 3 (aucun appel à `SetCausalReadRisky` ni `SetUseGrvCache` dans le code) ; 4 (le budget existe, `scripts/dev-gt` passe 60 s ; le défaut reste 10 s, à régler au déploiement) ; 6 en partie, autrement que prévu : la cellule multi-région se déclare par `-mrsc-cell` et `-mrsc-regions` (D18), pas dans le service de placement ; 10 : runbook court dans [ops.md](ops.md) ;
- pas fait : 2 (la région active n'est exposée ni dans `dynafdbctl status`, ni dans les métriques, ni dans `/readyz`) ; l'alerte sur `cluster.datacenter_lag` du point 6 ; 7 (streams après bascule ou reprise forcée, non mesuré) ; 8 et 9 (rien dans `deploy/k8s` pour une topologie multi-région) ;
- 5 : des dynafdb ont tourné sur le labo depuis (D18, `-throttle=off`), les jobs à bail y ont marché ; le throttling multi-pod n'y a pas été essayé.

## Incertain, non vérifié

- Aucun chiffre WAN : tout est en boucle locale, sur un conteneur partagé (bruit des autres agents).
- Le blocage de la rebascule (3/10) : cause non trouvée, reproduit seulement en boucle locale avec le moteur `memory` et des processus `single`.
- Les règles de DynamoDB MRSC citées viennent de la doc AWS et de [global-tables.md](global-tables.md) §9, non vérifiées (pas d'accès au vrai service).
- Aucune perte n'a été observée après `force_recovery_with_data_loss` dans les coups simples (7 passes), sans explication ; seul le scénario en deux temps de `TestForcedRecoveryLoss` en montre. Le RPO d'une vraie perte de région avec WAN n'est pas chiffré.
- Débit d'écriture pendant une panne de DC (« roughly 1/3 » selon la doc) : non mesuré.
- Une seule taille de cluster (9 processus, redondance `single`) ; rien sur `double`/`triple`, `two_satellite_*`, ni le moteur `ssd`.
