# Suites de conformité externes

`run.sh` fait tourner deux suites de tests boîte noire écrites par d'autres
(boto3 + pytest) contre DynamoDB Local puis contre dynafdb, et compare.

| Suite | Source | Licence | Version figée |
|---|---|---|---|
| `extenddb` | ExtendDB, `tests/test_*.py` | Apache-2.0 | commit `53bae2213119b9560aaeb545a1f912add61e314a` |
| `extenddb-py` | ExtendDB, `tests/python/test_*.py` | Apache-2.0 | même commit |
| `alternator` | ScyllaDB, `test/alternator/test_*.py` | AGPL-3.0 | tag `scylla-6.2.3` |

Les suites sont clonées dans `tmp/` (ignoré par git) et rien n'en est copié
dans le dépôt. Pour Alternator, c'est voulu : depuis fin 2024, la branche
principale de ScyllaDB est sous « ScyllaDB Source-Available License », qui
limite l'usage du logiciel à l'évaluation et à l'amélioration de ScyllaDB.
On s'en tient donc au dernier tag publié sous AGPL (6.2.3), exécuté depuis
`tmp/` sans être redistribué.

## Lancer

```sh
scripts/dev-serve                       # dynafdb sur :8000
test/conformance/run.sh                 # clone, Local, dynafdb, tableau
```

`scripts/dev-serve` lance dynafdb avec `-throttle=off` : DynamoDB Local ne
throttle pas, la référence non plus. Un serveur lancé autrement (binaire nu :
`-throttle` vaut `on`) peut refuser des tests qui écrivent beaucoup sur des
tables provisionnées à 1-5 unités.

Variables : `LOCAL_URL` (défaut `http://localhost:8001`), `DYNAFDB_URL`
(défaut `http://localhost:8000`), `PY` (Python avec boto3 et pytest, défaut
`~/Dev/perso/dynafdb-tools/.venv/bin/python`), `JOBS` (fichiers en parallèle,
8), `SUITES` (sous-ensemble de `extenddb,extenddb-py,alternator`), `FILES`
(regexp sur les noms de fichiers), `RESUME=1` (garde les résultats déjà là et
ne lance que les fichiers manquants), `CONFORMANCE_ACCESS_KEY` et
`CONFORMANCE_SECRET_KEY` (la clé dont les suites signent, `x` et `x` par
défaut).

Sous-commandes : `fetch`, `local`, `dynafdb`, `report`. Exemple, refaire un
fichier contre un serveur lancé sur un autre port :

```sh
FILES='test_query_key_size' DYNAFDB_URL=http://<ip du conteneur>:8021 test/conformance/run.sh dynafdb
test/conformance/run.sh report
```

Durée : une quinzaine de minutes par cible avec `JOBS=8`.

## Ce que ça mesure

- Un processus pytest par fichier, résultat en JUnit XML dans
  `tmp/conformance/<cible>/<suite>/`. Un fichier qui a des échecs est relancé
  une fois ; un test compte comme passé si une des deux tentatives passe
  (Local et le cluster FDB sont partagés avec d'autres clients).
- La référence, ce sont les tests qui passent sur DynamoDB Local. Un test
  ignoré, en xfail ou en échec sur Local ne compte pas. dynafdb est noté sur
  cette référence seulement.
- `report` écrit `tmp/conformance/report.md` (passés et échoués par fichier,
  pour les deux cibles) et `tmp/conformance/dynafdb-failures.tsv` (les tests
  de référence qui échouent sur dynafdb).

### La note « service »

C'est elle qui dit si dynafdb répond comme le vrai DynamoDB. `report` la donne
après le tableau de référence et l'écrit dans `tmp/conformance/service.md` ;
les tests qui y échouent sont dans `tmp/conformance/service-failures.tsv`.

- Elle compte tous les tests qui ont tourné sur dynafdb, que Local les passe
  ou non, sauf les ignorés (et xfail) et les exclus. Passés, échoués et exclus
  par fichier et au total, puis le nombre d'exclus par raison.
- Les exclus viennent de `excluded/*.tsv`, un fichier par domaine. Une ligne
  par règle, trois colonnes séparées par des tabulations : regexp sur
  `suite/fichier` (sans `.py`), regexp sur le nom du test
  (`classe::test[paramètres]`), raison. Les regexps sont cherchées, pas
  ancrées : mettre `^` et `$` au besoin. `#` en début de ligne commente.
- On n'exclut que ce qui est hors sujet : l'utilisateur administrateur
  d'ExtendDB, l'IAM, la recherche vectorielle... Un test difficile à passer
  reste un échec. Une règle qui ne correspond à aucun test est signalée.
- « not verifiable here » en tête d'une raison : le comportement est bien celui
  de DynamoDB, mais le test ne peut pas tourner ici (utilisateur administrateur
  d'ExtendDB, configuration de Scylla, format de jeton interne). Rien n'est
  prouvé pour ces tests-là, ni dans un sens ni dans l'autre.

Les deux suites visent le vrai DynamoDB : ExtendDB a mesuré ses attentes sur
le service (us-east-1), Alternator les a écrites contre lui. Un test qui
échoue sur Local décrit souvent un comportement du vrai service que Local
n'a pas ; il sort de la référence, pas de la note « service » (décision D13).

Limite de la note : une vingtaine de fichiers d'ExtendDB portent deux attentes,
celle du service et celle d'ExtendDB, et choisissent la seconde dès que
`EXTENDDB_TEST_ENDPOINT` est posé (`_is_real_dynamodb()` dans `conftest.py`),
donc toujours ici. Répondre comme le service y fait échouer le test : lire le
test avant de suivre son message, et garder la réponse du service.

## Adaptations

- Fichiers exclus d'avance, parce qu'ils testent le produit lui-même et pas
  l'API DynamoDB (ils échouent ou sont ignorés sur Local de toute façon) :
  ExtendDB `test_cli_*`, `test_console_*`, `test_mongodb_*`, `*sqlite*`,
  `test_backup_*`, `test_restore_*`, `test_import_*`, `test_continuous_backups`,
  l'IAM et les autorisations (`test_auth_*`, `test_authz_*`, `test_abac`,
  `test_iam_*`, `test_fgac_*`, `test_policy_*`, `test_resource_policy*`,
  `test_tag_request_*`, `test_dynamodb_attributes_*`,
  `test_dynamodb_condition_key*`, `test_arn_condition*`, ...), les métriques,
  la recherche vectorielle, `test_rate_limiting` ; Alternator `test_cql_rbac`,
  `test_scylla`, `test_system_tables`, `test_tracing`, `test_metrics`,
  `test_cors`, `test_health`, `test_authorization`, `test_service_levels`,
  `test_audit`, `test_logs`, `test_tablets`, `test_https`. La liste exacte est
  dans `conformance.py` (`EXTENDDB_EXCLUDE`, `ALTERNATOR_EXCLUDE`).
- Alternator : `stubs/` fournit des modules `allure` et `cassandra` factices
  (le harnais les importe pour son rapport et pour lire un rôle CQL),
  `--runxfail` fait tourner les tests qu'Alternator marque xfail (des
  comportements DynamoDB que Scylla n'a pas), et `run.sh` remplace dans la
  copie de `tmp/` le contrôle de santé `assert response.ok` (GET / doit
  répondre 2xx) par « pas de 5xx », parce que Local répond 400 sur `/`.
  Il ajoute aussi le PID (7 chiffres) aux noms de tables
  `alternator_Test_<ms>` : uniques dans un processus pytest seulement, ils
  se rencontraient entre fichiers lancés en parallèle (« Cannot create
  preexisting table » sur `test_list_streams_paged_with_new_table`, qui crée
  34 tables, aux deux tentatives, le 22/12/2026).
- dynafdb tourne sans authentification : les tests qui envoient des requêtes
  non signées ou mal signées ne disent rien de dynafdb. Avec
  `scripts/dev-serve <port> -auth signed`, une requête non signée est refusée
  (`MissingAuthenticationTokenException`) et toute signature acceptée, comme
  sur Local : les lignes non signées de `test_syntax_fault_message` passent
  alors (7 tests de la référence).
- Les tests qui signent mal ou avec une clé inconnue demandent un vrai contrôle
  des signatures (`test_syntax_fault_message`, `test_request_nesting_depth`,
  `test_presigned_query_with_header` : une quarantaine) : lancer le serveur
  avec `-auth sigv4`, créer une clé (`dynafdbctl keys create -admin`) et la
  donner par `CONFORMANCE_ACCESS_KEY` et `CONFORMANCE_SECRET_KEY`.
