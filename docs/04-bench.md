# Campagne de charge P4

Mesures du 21 décembre 2026, faites sur un seul Mac. Elles disent où ça coince sur une machine et ce qu'il faut regarder sur un vrai cluster. Elles ne prouvent pas que dynafdb passe à l'échelle horizontalement : la section « Ce que ça ne prouve pas » le détaille, et la sortie P4 du plan (une courbe sur un vrai cluster) reste à faire.

![Débit par nombre de processus API et p99 de C](04-bench-scaling.svg)

## En bref

- Sur ce conteneur, le plafond des lectures est dans la couche API, pas dans FoundationDB. Une lecture (GetItem) coûte 140 à 190 µs de CPU serveur. Un processus API plafonne vers 20 000 à 21 600 lectures/s, quel que soit le nombre de clients (128, 256 ou 512), alors que le conteneur garde 47 % de CPU libre : la limite est par processus. Cause probable, non démontrée : le thread réseau du client FDB (un seul par processus), mesuré à 82 % d'un cœur à ce régime. Avec 2 processus : 29 400 lectures/s (+36 %) ; avec 4 : 30 700, le conteneur n'ayant plus que 17 % de CPU libre.
- Passer de 3 à 6 processus FDB ne change rien en lecture (C : 23 800 → 23 600 ops/s) : FDB n'est pas le facteur limitant ici.
- Les écritures en loi zipfienne (A, F) plafonnent vers 7 500 à 8 800 ops/s, quel que soit le nombre de processus API. Les clés les plus demandées entrent en conflit : 0,11 conflit FDB par opération à 128 clients, p99 des updates à 430-470 ms, p99,9 à 2,5 s, max 6,6 à 7,6 s (le budget de retry est de 10 s).
- Item chaud : environ 500 à 580 `UpdateItem ADD`/s sur une seule clé, quel que soit le nombre d'écrivains. Le p99 passe de 3 ms (1 écrivain) à 1,3 s (64 écrivains). Sur 10 clés : 2 900/s à 64 écrivains.
- GSI : en PutItem qui déplace chaque entrée d'index, 1 GSI fait perdre 23 % du débit d'écriture, 5 GSI 60 %. Le temps de commit passe de 2,0 à 5,6 ms.
- Aucune erreur 500 ni 503 dans les fenêtres mesurées (24,8 millions d'opérations), ni côté client ni dans les compteurs des serveurs. Les chauffes ne sont pas comptées. Les seules erreurs sont les `ProvisionedThroughputExceededException` voulues de la mesure avec throttling.
- `GOGC=off` avec `GOMEMLIMIT` est dangereux avec les bindings FDB : le processus monte à 3,4 Go de RSS pour 0,6 Go de tas Go, et le débit s'effondre (587 ops/s au lieu de 15 600). Explication probable : les bindings libèrent la mémoire C des transactions et des futures dans des finaliseurs, qui n'attendent que le GC.
- DeleteTable sur 1,45 Go : réponse en 19 ms, table invisible à 60 ms, données effacées en moins de 10 s, disque FDB rendu en 30 s. Second essai sur 1,08 Go : 137 ms.

## Matériel et environnement

| | |
|---|---|
| Machine | Mac Apple M2 Pro (8 cœurs performance + 4 efficacité, 32 Go), macOS 27.0.1 |
| Conteneur | Apple `container` 1.4.1, un seul conteneur `dynafdb-dev` : 6 CPU et 8 Go annoncés par `container ls` (`nproc` en voit 7 dans le conteneur), Linux 6.18 arm64 |
| FoundationDB | 7.4.8, 3 processus `fdbserver` dans le conteneur, redondance `single`, moteur `ssd-2`, un seul disque (image ext4 sur l'APFS de l'hôte), `--knob_disable_posix_kernel_aio=1` |
| dynafdb | `scripts/dev-cluster` : N processus `-roles api` (1, 2 ou 4) et 1 worker, cellule `bench`, `-auth none`, `-throttle=off` sauf mention, Go 1.25.14 |
| Client | `cmd/dynafdb-bench` sur l'hôte (macOS), donc hors des 6 CPU du conteneur, joint par le réseau virtuel (192.168.64.3). Même machine physique. |
| Données | Table `bench_ycsb`, 1 000 000 items d'environ 1 000 octets (taille DynamoDB), étendue à environ 1,3 M par les insertions de D et E, 1,45 Go de clés-valeurs dans FDB à la fin |

Client, serveurs et FDB partagent la même puce, la même mémoire et le même SSD. FDB n'a aucune réplication. Les chiffres valent pour cette machine, pas pour un déploiement.

## Méthode

### Le générateur

`cmd/dynafdb-bench` (Go) reprend les charges du cœur YCSB avec les mêmes proportions et les mêmes générateurs : zipfienne brouillée de YCSB (θ = 0,99, FNV-1a 64, constantes de `ScrambledZipfianGenerator`, vérifiées contre `Utils.fnvhash64` lancé en Java), « latest » (`SkewedLatestGenerator`) pour D, uniforme sur option.

| Charge | Opérations | Clés |
|---|---|---|
| A | 50 % GetItem, 50 % UpdateItem (`SET` d'un champ) | zipfienne |
| B | 95 % lecture, 5 % update | zipfienne |
| C | 100 % lecture | zipfienne |
| D | 95 % lecture, 5 % insertion (PutItem) | les derniers insérés |
| E | 95 % Query courte (`pk = :p AND sk >= :id`, Limit 1 à 100), 5 % insertion | zipfienne |
| F | 50 % lecture, 50 % lecture-modification-écriture (GetItem puis UpdateItem, chronométrés ensemble) | zipfienne |
| W | 100 % PutItem sur des clés existantes (coût des GSI) | uniforme |
| H | 100 % UpdateItem `ADD c :one` sur 1 ou K clés (items chauds) | uniforme sur K |

Schéma : clé de partition `pk` = `"p"` + id/1000 sur 7 chiffres, clé de tri `sk` = id (nombre), dix champs de 92 octets. E lit donc une plage d'une partition de 1 000 items : une Query s'arrête à la fin de la partition (écart avec le `scan` de YCSB, qui traverse les clés). Un item `meta` garde le prochain id d'insertion, pour que D et E prolongent l'espace de clés d'un passage à l'autre.

Ce que fait le générateur, et pourquoi :

- aucun retry côté client (`aws.NopRetryer`) : chaque throttling, 500 ou 503 compte dans le tableau des erreurs (par nom d'erreur et statut HTTP) et aucune latence ne contient de backoff client ;
- chaque client a une requête en vol ; débit maximal par défaut, ou `-target` : chaque client suit un calendrier fixe et la latence part de l'heure prévue (pas d'omission coordonnée) ;
- histogrammes log-linéaires (erreur ≤ 1,6 %), p50, p95, p99, p99,9 et max par opération, mesurés après 10 s de chauffe sur une fenêtre de 30 s. Une opération compte si elle se termine dans la fenêtre ; celles encore en vol à la fin sont ignorées, ce qui sous-estime un peu p99,9 et max ;
- `-admin` lit `/metrics` de chaque serveur au début et à la fin de la fenêtre : CPU des processus, retries FDB par code (1020 = conflit), commits et leur durée, GC, réponses non 200 ;
- les clients se répartissent sur la liste des processus API (client i → endpoint i mod n), sans le répartiteur `deploy/dev/lb`, pour ne pas ajouter de saut ;
- garde-fou disque : arrêt (code 4) si l'espace libre de l'hôte passe sous `-min-free-mb`.

Deux clients sont disponibles. `-client sdk` passe par aws-sdk-go-v2, le vrai client. `-client raw` construit le JSON 1.0 à la main (`-auth none` seulement). Sur A à 32 clients, le SDK coûte 166 µs de CPU client par opération, le JSON direct 89 µs. Le débit est le même aux variations près (6 445 / 6 900 / 6 085 ops/s en SDK pour 1, 2 et 4 processus, contre 7 460 / 5 185 / 6 996 en direct). Avec le SDK, il faudrait 4 cœurs de l'hôte pour 24 000 ops/s : la campagne utilise donc `raw`, avec des points de contrôle en SDK.

### YCSB lui-même

YCSB est en Java. Le binding DynamoDB 0.17.0 (AWS SDK for Java 1.10.48, de 2016) se lance sans peine avec un endpoint : `test/bench/ycsb-java.sh` le télécharge (30 Mo) et le fait tourner sur une table à clé de hachage seule (son mode `HASH`). Mesure de contrôle, 1 processus API, 32 threads, 100 000 enregistrements, charge A pendant 30 s :

| | ops/s | read moy. | read p99 | update moy. | update p99 | erreurs |
|---|---:|---:|---:|---:|---:|---:|
| YCSB 0.17.0 (Java) | 6 070 | 3,5 ms | 20,9 ms | 7,0 ms | 47,6 ms | 0 |
| dynafdb-bench (`m1-A-p1-c32`, 1 M items) | 7 460 | 2,6 ms | 19,3 ms | 6,0 ms | 57,9 ms | 0 |

Les ordres de grandeur concordent. On garde le générateur Go parce qu'il sait répartir les clients sur plusieurs endpoints, faire E en Query, lire les métriques des serveurs, et qu'il ne dépend pas d'un SDK Java en fin de vie. Chargement YCSB : 4 116 PutItem/s (un par requête, 32 threads).

### Les scripts

Tout est dans `test/bench/`, lancé depuis l'hôte. Les résultats JSON et texte vont dans `$OUT` (par défaut `tmp/bench`). Ceux de cette campagne sont gardés dans `test/bench/results/2026-12-21/` (sans les passages à taux fixe trop proches de la saturation, écartés). `go run ./test/bench/plot -dir test/bench/results/2026-12-21 -svg docs/04-bench-scaling.svg` produit les tableaux Markdown et la figure.

| Script | Mesure |
|---|---|
| `load.sh` | chargement initial (BatchWriteItem de 25 items) |
| `matrix.sh` | (1) A à F × 1, 2, 4 processus API × 8, 32, 128 clients, plus les points SDK |
| `hot.sh` | (2) items chauds, 1 et 10 clés, 1 à 64 écrivains |
| `gsi.sh` | (3) PutItem sur tables à 0, 1 et 5 GSI |
| `gc.sh` | (4) réglages GC, profil CPU, threads du processus |
| `throttle.sh` | throttling activé : surcoût, puis table provisionnée |
| `fdbscale.sh` | 3 contre 6 processus FDB (ajout, mesure, exclusion, retour à l'état initial) |
| `drop.sh` | (5) DeleteTable de la table chargée |
| `ycsb-java.sh` | contrôle avec YCSB Java |

`scripts/dev-cluster` a reçu une option `-env "K=V ..."` (variables d'environnement des processus dynafdb) pour `gc.sh`.

## Chargement initial

1 000 000 items par 4 processus API, 64 clients, BatchWriteItem de 25 items : 45,7 s, soit 21 900 items/s (22 Mo/s). Batch : p50 56 ms, p99 230 ms. Aucun `UnprocessedItems`, aucune erreur. CPU serveur 2,3 cœurs au total : c'est la latence des commits qui limite (20 ms en moyenne pour 25 Ko), pas le CPU. Pendant le chargement, la transaction de lecture du catalogue qui précède chaque requête (`TableForRequest`) prend 10 ms en moyenne.

## (1) Débit et latence selon les processus API et les clients

Débit (ops/s), throttling off, client JSON direct :

| Charge | 1 API, 8 cl. | 1 API, 32 | 1 API, 128 | 2 API, 8 | 2 API, 32 | 2 API, 128 | 4 API, 8 | 4 API, 32 | 4 API, 128 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 3 328 | 7 460 | 8 557 | 3 352 | 5 185 | 8 779 | 3 344 | 6 996 | 8 376 |
| B | 6 007 | 11 778 | 18 048 | 5 765 | 13 294 | 20 503 | 5 457 | 11 983 | 19 219 |
| C | 7 315 | 15 538 | 20 076 | 6 958 | 16 765 | 23 913 | 6 449 | 15 460 | 23 754 |
| D | 6 601 | 14 150 | 19 665 | 6 334 | 14 475 | 22 263 | 4 787 | 13 481 | 21 353 |
| E | 2 014 | 3 182 | 3 960 | 2 027 | 2 830 | 4 253 | 2 008 | 2 890 | 3 890 |
| F | 2 574 | 5 968 | 6 909 | 2 701 | 6 049 | 7 636 | 2 583 | 6 014 | 7 489 |

p99 en ms (pour A, B, D, F : lecture / écriture ; E : scan) :

| Charge | 1 API, 32 | 1 API, 128 | 2 API, 32 | 2 API, 128 | 4 API, 32 | 4 API, 128 |
|---|---:|---:|---:|---:|---:|---:|
| A | 19 / 58 | 52 / 468 | 36 / 70 | 29 / 472 | 21 / 50 | 35 / 426 |
| B | 8 / 19 | 16 / 33 | 7 / 16 | 14 / 32 | 7 / 17 | 17 / 38 |
| C | 3,4 | 10,6 | 3,6 | 9,8 | 4,0 | 12,1 |
| D | 6,0 / 5,9 | 13 / 19 | 6,0 / 8,0 | 12 / 17 | 6,2 / 8,2 | 14 / 22 |
| E | 19 | 62 | 45 | 60 | 26 | 65 |
| F (lecture / rmw) | 14 / 77 | 45 / 338 | 17 / 52 | 27 / 296 | 11 / 63 | 32 / 300 |

C avec plus de clients (passage séparé, après un rechargement de 1 M items) :

| C | 1 API | 2 API | 4 API |
|---|---:|---:|---:|
| 256 clients | 21 629 ops/s, p99 19 ms | 27 833, p99 18 ms | 27 490, p99 22 ms |
| 512 clients | 20 225, p99 37 ms | 29 383, p99 34 ms | 30 687, p99 36 ms |
| CPU libre du conteneur (`top`) | 47 % (256 cl.) | 27 % (512 cl.) | 17 % (512 cl.) |

Le tableau complet (p50, p95, p99,9, CPU serveur, conflits par opération, CPU client) se régénère avec `test/bench/plot`.

Ce qu'on en tire :

- **Lectures (B, C, D) : limitées dans la couche API.** À 1 processus API sur C, `top` montre le processus dynafdb à 306-312 % et les trois `fdbserver` à 14-20 % chacun. Un processus plafonne vers 20 000-21 600 lectures/s de 128 à 512 clients avec 47 % de CPU libre dans le conteneur : la limite est propre au processus. Le thread réseau du client FDB (`fdb_run_network`, en C) y prend 82 % d'un cœur (16,5 s sur 20 s au profil, et le thread le plus chargé dans `/proc/<pid>/task`) : c'est le suspect, sans preuve qu'il soit saturé. À 2 processus, chacun prend 215 % et le débit monte de 36 % ; à 4, chacun 123 %, le conteneur n'a plus que 17 % de CPU libre et le gain n'est plus que de 4 %.
- **Écritures zipfiennes (A, F) : limitées par les conflits.** Le débit ne bouge pas avec les processus API (8 400 à 8 800 ops/s à 128 clients). Les `fdbserver` sont à 45-50 %, le processus API à 60 %. Les updates des clés les plus demandées se battent : 0,11 conflit (FDB 1020) par opération à 128 clients, et une longue traîne (p99,9 des updates à 2,3-2,5 s, max 6,6 s). C'est l'écart « items chauds » du plan, vu à travers une charge standard : avec la zipfienne brouillée de YCSB (θ = 0,99, zeta calculée sur 10^10 items), la clé la plus demandée reçoit environ 3,8 % des opérations, soit environ 160 écritures/s sur une seule clé à 8 400 ops/s.
- **E (scans courts) : coût CPU par item lu.** 4 000 Query/s d'environ 50 items, soit 200 000 items/s, avec 4,4 à 5,1 cœurs côté API : environ 22 µs de CPU par item renvoyé (décodage, projection, JSON).
- **Placement du client.** Le même C (1 API, 64 clients) lancé depuis le conteneur fait 20 500 ops/s, contre 18 100 depuis l'hôte (+13 %), alors qu'il prend alors du CPU au conteneur. Le réseau virtuel coûte du CPU au serveur : 136 µs/op contre 166 µs/op. Le client consomme 41 µs/op sous Linux, 73 µs/op sous macOS.

## (2) Items chauds

`UpdateItem ADD c :one` (non idempotent : marqueur D11 dans chaque transaction), 2 processus API, 30 s :

| Clés | Écrivains | ops/s | p50 ms | p99 ms | p99,9 ms | conflits FDB / op |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 493 | 2,0 | 3,1 | 7,8 | 0 |
| 1 | 4 | 509 | 2,0 | 133 | 684 | 0,26 |
| 1 | 16 | 530 | 2,1 | 600 | 1 283 | 0,92 |
| 1 | 64 | 584 | 12,4 | 1 317 | 2 231 | 2,49 |
| 10 | 1 | 296 | 2,0 | 31 | 83 | 0 |
| 10 | 4 | 1 181 | 2,1 | 23 | 47 | 0,15 |
| 10 | 16 | 2 168 | 2,1 | 68 | 215 | 0,46 |
| 10 | 64 | 2 939 | 5,1 | 329 | 784 | 0,99 |

Une clé encaisse environ 500 à 580 incréments/s : un écrivain seul enchaîne déjà ses transactions en 2 ms (lecture de version, lecture de l'item, commit), et davantage d'écrivains n'ajoutent que des conflits. DynamoDB annonce 1 000 écritures/s par partition (non vérifié). L'écart est donc d'environ 2x sur le débit, et bien pire sur la latence : la traîne vient des backoffs de retry (plafonnés à 250 ms par `fdbx`). Aucune requête n'a épuisé son budget de 10 s : pas de 503. (Le passage 10 clés / 1 écrivain, plus lent que 1 clé / 1 écrivain, n'est pas expliqué ; sa médiane est la même, c'est la traîne qui diffère.)

## (3) Coût d'un GSI sur l'écriture

PutItem sur 20 000 clés existantes (charge W), items identiques dans les trois tables (attributs `g0`..`g4` toujours écrits, environ 1 050 octets), GSI `gsi<i>` sur `g<i>` en projection ALL, nouvelles valeurs à chaque écriture (chaque entrée d'index est effacée et réécrite), 2 processus API, 32 clients :

| GSI | ops/s | p50 ms | p99 ms | p99,9 ms | commit FDB moyen | CPU serveur / op |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 6 632 | 3,5 | 45,9 | 71,8 | 1,97 ms | 276 µs |
| 1 | 5 130 (−23 %) | 4,3 | 64,7 | 85,5 | 2,73 ms | 274 µs |
| 5 | 2 666 (−60 %) | 7,4 | 89,7 | 152 | 5,59 ms | 312 µs |

Le CPU par opération bouge peu : le surcoût est dans la durée du commit, qui triple avec 5 GSI. Les écritures d'index sont des `set`/`clear` aveugles (D6) et ne créent pas de conflit (0,001 conflit/op dans les trois cas). La cause exacte de la hausse du commit (taille de la transaction, résolveur, journal sur un seul disque) n'a pas été isolée.

## (4) GC Go et profil CPU

### Réglages du GC

Un processus API, 32 clients, cinq réglages. Taux fixe sous la saturation (A à 4 000 ops/s, C à 8 000) et débit maximal :

| Réglage | A 4 000/s : p99 lecture / update | C 8 000/s : p99 | C max : ops/s, p99 | GC pendant 30 s (C max) | CPU / op (C max) | RSS |
|---|---|---:|---|---:|---:|---:|
| défaut (GOGC=100) | 300 / 308 ms | 4,2 ms | 15 618, 3,5 ms | 5 689 | 168 µs | 70-86 Mo |
| GOGC=200 | 76 / 84 ms | 5,5 ms | 16 465, 4,3 ms | 1 667 | 152 µs | 83 Mo |
| GOGC=400 | 89 / 96 ms | 6,4 ms | 15 886, 6,8 ms | 664 | 153 µs | 107-134 Mo |
| GOGC=400 + GOMEMLIMIT=1GiB | 81 / 91 ms | 6,5 ms | 15 914, 6,8 ms | 666 | 153 µs | 107-122 Mo |
| GOGC=off + GOMEMLIMIT=1GiB | — | — | **587**, 583 ms | 0 | 1 183 µs | **3,4-3,6 Go** |

- Le tas vivant est minuscule (4 Mo en service) : avec GOGC=100, le GC tourne environ 190 fois par seconde. GOGC=200 le divise par 3,4 et économise 6 à 10 % de CPU par opération. Le p99 n'est pas dominé par le GC : les pauses STW cumulées font 0,3 à 0,8 s sur 30 s, réparties sur des milliers de cycles de quelques dizaines de µs.
- Le p99 de A à taux fixe vient des updates lentes (conflits) : chaque client a une requête en vol, et les opérations prévues derrière une update à 50 ms attendent. L'écart entre « défaut » (300 ms) et les autres (80-90 ms) ne se reproduit pas d'un passage à l'autre (un passage de contrôle en défaut, mesuré seconde par seconde, donne 84 / 94 ms) : c'est du bruit dû aux conflits.
- **GOGC=off + GOMEMLIMIT est à proscrire.** Le tas Go est resté sous 1 Go, le processus API a atteint 3,4 Go de RSS (le worker, lancé avec le même réglage, 1,1 Go), le conteneur a manqué de mémoire (101 Mo disponibles) et le débit est tombé à 587 ops/s. Explication probable, cohérente avec le code mais pas démontrée : les bindings Go de FDB libèrent la mémoire C des transactions et des futures dans des finaliseurs (`runtime.SetFinalizer` dans `database.go` et `futures.go` des bindings), qui ne tournent qu'après un GC, et GOMEMLIMIT ne compte pas cette mémoire. Recommandation : GOGC=200, et si on pose GOMEMLIMIT, le laisser bien en dessous de la limite mémoire du pod, avec un GOGC fini.

### Profil CPU (A, 1 processus API, débit maximal, 30 s)

`/debug/pprof/profile` : 41,7 s d'échantillons sur 30 s (1,4 cœur). Top 10 par temps propre :

| # | Fonction | flat | cum |
|---:|---|---:|---:|
| 1 | `runtime.cgocall` (appels au client FDB en C) | 41,6 % | 45,3 % |
| 2 | `runtime.futex` | 8,1 % | 8,1 % |
| 3 | `internal/runtime/syscall.Syscall6` (réseau HTTP) | 4,1 % | 4,1 % |
| 4 | `runtime.memclrNoHeapPointers` | 2,0 % | 2,0 % |
| 5 | `runtime.nanotime` | 1,8 % | 1,8 % |
| 6 | `runtime.greyobject` (GC) | 1,1 % | 1,4 % |
| 7 | `runtime.mallocgcSmallScanNoHeader` | 1,1 % | 5,1 % |
| 8 | `runtime.scanobject` (GC) | 1,1 % | 3,6 % |
| 9 | `runtime.mallocgc` | 0,8 % | 9,2 % |
| 10 | `runtime.(*mspan).writeHeapBitsSmall` | 0,7 % | 0,7 % |

D'où viennent les appels C (`go tool pprof -peek runtime.cgocall`) : `fdb_run_network` 13,6 s (72 % de cgocall : le thread réseau, environ 0,45 cœur sur ce passage A), `fdb_transaction_set_option` 1,1 s, `fdb_database_create_transaction` 1,0 s, `fdb_transaction_add_conflict_range` 0,5 s, `fdb_future_destroy` 0,4 s, puis `get`, `get_range`, `transaction_destroy`, `clear_range`, `set`. Sur C à 256 clients (1 API, profil `c1-profile.txt`), le même thread monte à 16,5 s sur 20 s, soit 82 % d'un cœur. Attention en lisant `top -H -p <pid>` : la ligne du thread principal (TID = PID) y affichait 99,9 % alors que `/proc/<pid>/task/<pid>/stat` lui donne un temps CPU nul ; c'est la ligne à 82 % qui est le thread réseau.

En cumulé, côté dynafdb : `engine.UpdateItem` 17 %, `engine.GetItem` 9,6 %, `catalog.Get` via `engine.TableForRequest` 7,0 % (une transaction de lecture séparée pour trouver la table, avant celle de l'opération), `fdbx.newTx` 6,2 % (dont `setOptions` 3,0 %), `fdbx.MetadataVersion` 4,3 %, `protocol.Unmarshal` 3,8 %, GC en arrière-plan 5,4 %. En allocations, `types.decodeEntries` (décodage des items) fait 16 % des octets alloués, suivi de l'encodage des items, de `CloneItem` et de `GoBytes`.

### Ce qu'il faudrait optimiser, par gain attendu

1. **Le plafond par processus API.** Hypothèse à vérifier : le thread réseau FDB (un seul par processus, 82 % d'un cœur au plafond). En attendant, plusieurs processus API par nœud, chacun avec peu de cœurs (GOMAXPROCS = 2, par exemple), plutôt qu'un gros processus. À essayer : l'option réseau `client_threads_per_version` (plusieurs threads client, qui demande la bibliothèque client externe), et mesurer si le plafond bouge.
2. **Une transaction par requête au lieu de deux.** `TableForRequest` ouvre une transaction de lecture rien que pour le descripteur, puis l'opération en ouvre une autre et relit le descripteur dedans. Au profil, `catalog.Get` pèse 7,0 % du CPU, et cette transaction a pris 10 ms en moyenne pendant le chargement. La regrouper avec celle de l'opération supprime une lecture de version et une création de transaction par requête ; le gain en débit n'est pas mesuré. Il faut garder l'ordre des erreurs de DynamoDB (table absente avant validation des valeurs) : c'est un changement du moteur, pas une retouche.
3. **Les options de transaction** (`setOptions`, 3 %) : timeout, taille maximale et délai de retry peuvent être posés une fois sur la base (`transaction_timeout`, `transaction_size_limit`, `transaction_max_retry_delay`) au lieu de chaque transaction.
4. **Marqueurs D11 sur chaque UpdateItem.** `WriteOp.Idempotent` ne retient que Put et Delete inconditionnels : un `SET` de valeurs constantes sans condition ni ReturnValues est aussi rejouable, et pourrait éviter le marqueur (une clé de plus par écriture, puis le ramassage `engine.marker-gc`).
5. **Allocations du codec** (`decodeEntries`, `CloneItem`, encodage JSON) : pools de buffers, décodage paresseux pour les projections. C'est le risque « GC » du plan §9, mais il pèse moins que les points 1 et 2.
6. **Items chauds** : regrouper dans le processus API les écritures concurrentes sur une même clé (file par clé, puis plusieurs `ADD` dans une transaction). Gros changement (marqueurs, ReturnValues et conditions par requête) : à décider.

## (5) DeleteTable sur 1 Go (point P0)

`test/bench/drop.sh` après la campagne : table `bench_ycsb`, environ 1,3 M items, 1 451 Mo de clés-valeurs dans FDB (1 448 Mo dans les serveurs de stockage).

| Temps | Clés-valeurs FDB | Disque utilisé FDB |
|---|---:|---:|
| avant | 1 451 Mo | 2 225 Mo |
| réponse DeleteTable (`DELETING`) | 19 ms | |
| DescribeTable → ResourceNotFoundException | 60 ms | |
| +10 s | 30,5 Mo | 2 126 Mo |
| +20 s | 30,5 Mo | 1 403 Mo |
| +30 s et après | 30,5 Mo | 679 Mo |

Les 30,5 Mo restants comprennent une petite table de test oubliée (`bench_smoke`, 20 000 items) : après sa suppression, il reste 8,8 Mo dans tout le cluster (autres cellules comprises).

Second essai après le passage C à 256/512 clients : 1 M items rechargés, 1 078 Mo. Réponse en 137 ms, table invisible à 139 ms, clés-valeurs à 8,8 Mo à +10 s, disque FDB de 1 728 à 780 Mo en 20 s. L'écart de temps de réponse (19 contre 137 ms) n'est pas expliqué ; dans les deux cas la réponse ne dépend pas de la taille de la table.

Le `ClearRange` est une seule mutation : la requête répond en 19 à 137 ms, sans rapport avec la taille de la table. FDB rend l'espace en arrière-plan en moins de 30 s (fichiers des trois `fdbserver` : 185, 306 et 178 Mo ensuite). Sur l'hôte, l'image du volume (`volume.img`, ext4) ne rétrécit pas (3 687 → 3 695 Mo) : l'espace libéré reste réservé à l'image. À savoir pour un Mac au disque presque plein.

## Throttling activé

`-throttle=on`, 2 processus API :

- **Surcoût** sur la table à la demande (aucune limite atteinte), A à 32 clients : 6 793 ops/s, contre 5 185 à 7 460 ops/s avec throttling off (`m1-A-p*-c32`). Aucun surcoût mesurable, à la variance de A près (±20 %).
- **Limite** : table provisionnée à 2 000 RCU et 1 000 WCU, 10 000 items, A en uniforme. À 32 clients, lectures admises : 4 002/s, soit 2 000 RCU à 0,5 unité par GetItem ; updates admises : 1 000/s, soit 1 000 WCU. Le total des deux processus tombe sur le débit provisionné à 0,1 % près sur 30 s ; la part de chaque processus n'a pas été mesurée séparément. À 8 clients, les lectures (3 966/s, aucun refus) sont la charge offerte, pas la limite ; les updates sont limitées à 1 000/s. Refus : `ProvisionedThroughputExceededException` (400), 88 832 en 30 s à 8 clients, 775 048 à 32. Chaque refus coûte du CPU : 3,1 cœurs à 32 clients pour 5 000 opérations admises par seconde.

## 3 contre 6 processus FDB

`test/bench/fdbscale.sh` : 3 `fdbserver` de plus (ports 4503 à 4505, classe non fixée) dans le même conteneur. La répartition des données a fini en un peu plus d'une minute (environ 250 Mo par processus ensuite), avec une récupération qui a recruté 3 proxys de commit et 3 journaux. Puis `exclude` (55 s, jusqu'à « safe to remove »), arrêt, `include`, suppression des répertoires. Retour vérifié : 3 processus, `Healthy`, aucune exclusion, mêmes données.

| | A, 4 API, 128 clients | C, 4 API, 128 clients |
|---|---|---|
| 3 processus FDB | 8 443 ops/s, p99 update 447 ms | 23 834 ops/s, p99 12,0 ms |
| 6 processus FDB | 7 189 ops/s, p99 update 742 ms | 23 628 ops/s, p99 13,6 ms |

Rien à gagner ici : FDB n'est pas le goulot, et les 6 processus se partagent les mêmes CPU et le même disque. La baisse de 15 % sur A reste dans la variance de A d'un passage à l'autre (±20 %) ; la récupération a mis 3 journaux sur le même SSD, ce qui pourrait y contribuer, sans preuve.

## Ce que ça ne prouve pas

- **Ce n'est pas une preuve de scalabilité horizontale.** Tout tourne sur une machine : ajouter des processus API ajoute des threads réseau FDB, mais pas de CPU. La courbe plafonne à cause de la machine (un plafond par processus API, puis le CPU du conteneur). Elle ne dit rien de l'architecture, ni dans un sens ni dans l'autre.
- FDB est en redondance `single`, sur un disque, dans une VM : pas de réplication, pas de réseau entre processus, fsync sur une image disque. Les latences de commit et leur traîne ne valent rien pour un vrai cluster.
- Client et serveurs partagent la même puce. Le client est hors des 6 CPU du conteneur, mais il passe par un réseau virtuel qui coûte du CPU au serveur (voir le placement du client).
- 1 à 1,3 M items (1,45 Go), entièrement dans le cache des serveurs de stockage : aucune lecture disque en régime établi.
- Une seule table, des items de 1 Ko, pas de streams ni de TTL actifs pendant les mesures, `-auth none` (la vérification SigV4 n'est pas comptée).
- Passages de 30 s, un seul par point : pour A et F, la variance d'un passage à l'autre atteint ±20 % (A à 2 API et 32 clients : 5 185 ops/s, alors que 1 et 4 API donnent 7 460 et 6 996). Non expliqués non plus : le passage 10 clés / 1 écrivain des items chauds et la hausse du temps de commit avec les GSI.

La sortie P4 du plan (« courbe de passage à l'échelle publiée, avec ses limites », sur un vrai cluster) **reste à faire** sur du matériel dédié.

## Refaire la mesure sur Kubernetes

À faire sur un cluster dédié, jamais sur un contexte existant. Rien de ceci n'a été lancé ici.

1. **FDB** : chart `deploy/k8s/dynafdb` avec `fdb.create=true`, `fdb.redundancyMode=double`, `fdb.storageEngine=ssd-2` (ou `ssd-redwood-1` à comparer), des nœuds réservés à FDB (SSD NVMe locaux, `fdb.processCounts` et `fdb.roleCounts` dimensionnés : au moins 3 `log`, 8 `storage`, des `stateless` séparés), `fdb.networkPolicy` active. Noter la version, le nombre de processus par classe et le type de disque.
2. **API** : `api.hpa.enabled=false`, `api.replicas` fixé pour chaque palier (1, 2, 4, 8, 16), `api.resources` avec une limite CPU fixe (par exemple 2 vCPU et `GOMAXPROCS=2` via `dynafdb.env`, plus `GOGC=200`), `dynafdb.auth=sigv4` pour compter la vérification des signatures, throttling off (`dynafdb.extraArgs: ["-throttle=off"]`) pour le débit brut. Des nœuds API séparés de FDB.
3. **Clients** : `dynafdb-bench` dans un Job sur des nœuds à part (ni API ni FDB), assez de pods clients pour ne jamais saturer leur CPU (surveiller le `client CPU` du rapport). `-endpoints` vers le Service de l'API (ou la liste des pods pour éviter le kube-proxy), `-admin` vers les ports admin (9100) des pods API, `-client sdk` pour un point de contrôle par palier.
4. **Données** : au moins 100 M items de 1 Ko (100 Go, au-delà du cache des serveurs de stockage), chargés par `dynafdb-bench load` avec plusieurs Jobs sur des plages `-start` disjointes.
5. **Protocole** : pour chaque palier d'API, A à F avec 3 niveaux de clients jusqu'à saturation, 3 passages de 5 minutes après 1 minute de chauffe, médiane et écart. Puis, à nombre d'API fixe, plusieurs tailles de cluster FDB (par exemple 8, 16, 32 serveurs de stockage) pour la courbe « processus FDB ». Relever en parallèle `status json` (CPU par rôle, file des journaux, `ratekeeper_limited_by`) et les métriques Prometheus (`serviceMonitor.enabled=true`).
6. **Sortie** : débit et p99 par palier, avec le facteur limitant identifié à chaque fois (CPU API, thread réseau, ratekeeper, disque des journaux).
