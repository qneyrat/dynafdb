# Prompt de revue

À coller tel quel dans une nouvelle session (Claude Code ou autre agent), lancée depuis `~/Dev/perso/dynafdb`.

---

Tu fais une revue critique du dépôt Go `~/Dev/perso/dynafdb` (module `github.com/qneyrat/dynafdb`, Go 1.25). Le projet expose l'API Amazon DynamoDB (JSON 1.0, SigV4, SDK AWS inchangés) au-dessus de FoundationDB 7.4.8. Il a été écrit presque entièrement par des agents en deux jours. Environ 77 000 lignes de Go hors tests et 34 000 de tests, en 9 commits locaux, de `5ae8a32` à `dd3cecf`.

Les rapports des agents affirment que tout marche : 5 895/5 895 tests de conformité contre DynamoDB Local, linéarisabilité vérifiée sur 10 000 historiques, aucune écriture perdue sur une perte de région. Ton rôle est d'en douter. Je veux des bugs réels et des affirmations fausses, pas du style.

## À lire d'abord

- `README.md`, puis `docs/00-decisions.md` (décisions D1 à D22, la liste « À confirmer » en tête) et `docs/01-plan.md` (architecture §4 et §6, paragraphes « État » de P0 à P6).
- `docs/dev.md`, `docs/ops.md`, `docs/multi-region.md`, `docs/global-tables.md`.
- Le `doc.go` de chaque paquet que tu examines : il décrit le protocole prétendu. Compare-le au code.

## Priorités, dans cet ordre

1. **Pertes ou doubles applications d'écritures.**
   - Idempotence sur `commit_unknown_result` (D11, D20) : `internal/fdbx`, `internal/engine`, `internal/txn`.
   - Que se passe-t-il quand un rejeu arrive après une migration, ou dans une autre cellule ?
   - Un `ADD` peut-il s'appliquer deux fois ?
2. **Migration entre cellules** (`internal/migrate`, `internal/placement`, D16, D19).
   - Le fence logique empêche-t-il vraiment toute écriture sur la source après la version du fence ?
   - Le cache du routeur peut-il servir une lecture périmée ?
   - Course entre `DeleteTable` ou `CreateTable` et une migration.
   - Époques de l'annuaire, reprise après crash d'un superviseur.
3. **Backups et PITR** (`internal/backup`, D14, D21).
   - La coupe à une version est-elle vraiment globale ?
   - Ordre undo et replay, compaction qui retirerait un journal encore nécessaire.
   - Transaction FDB de plus de 10 Mo ou 5 s.
4. **MREC** (`internal/mrec`, D22).
   - HLC : horloge en avance, départage à égalité.
   - Last-writer-wins avec pierres tombales : résurrection, réécho, ordre par item, idempotence du rejeu.
   - Le vérificateur de convergence (`test/mrec`) vérifie-t-il ce qu'il prétend ?
5. **MRSC et plan de contrôle des global tables** (`internal/globaltables`, D17, D18).
   - Authentification HMAC entre régions : rejeu, comparaison à temps constant, secret dans les logs.
   - États des réplicas.
6. **Streams** (`internal/streams`, D8).
   - Numéros de séquence uniques et croissants par shard, y compris après un split et une migration.
   - Lignage parent/enfant, rétention de 24 h après `DeleteTable`.
7. **Index et transactions** (`internal/index`, `internal/txn`) : GSI synchrones (D6), backfill concurrent aux écritures, `TransactWriteItems` contre les conflits FDB.
8. **Sécurité** (`internal/sigv4`, `internal/server`, `-auth`) : vérification de signature, fenêtre de temps, taille des corps, panics atteignables par une requête.
9. **Tests qui ne testent rien.** Pour chaque affirmation chiffrée des docs (linéarisabilité, « 0 écriture perdue », fence p50 19 ms, conformité), retrouve le test ou le script qui la produit. Vérifie qu'il échouerait si le bug existait : témoin négatif, assertion réelle, pas de `t.Skip` silencieux.
10. **Honnêteté des docs.** Signale toute affirmation de `README.md` ou de `docs/01-plan.md` que le code ou les tests ne soutiennent pas.

Le style, le nommage et la couverture des cas triviaux ne m'intéressent pas.

## Environnement

- **Conteneur de dev** : les tests qui touchent FDB tournent dans le conteneur Apple `dynafdb-dev`, via `scripts/dgo`. Lance `scripts/dev-up` s'il est arrêté. Exemple : `scripts/dgo test -race ./internal/migrate/...`.
- **Tests multi-clusters** : ils demandent des variables d'environnement, voir `docs/dev.md` :
  - `DYNAFDB_TEST_CLUSTER2` avec `scripts/dev-fdb-solo` ;
  - `MREC_TEST_CLUSTERS` ;
  - `MR_LAB` avec `scripts/dev-mr`.
- **Oracle** : DynamoDB Local sur `http://localhost:8001` s'il tourne. Préfixe tes tables par `review_` et supprime-les à la fin.
- **Tes propres tests** : quand un bug se prouve par un test, écris-le dans un fichier `*_review_test.go` à part, et dis s'il échoue.

## Interdits

- **Kubernetes** : aucun `kubectl` ni rien qui contacte un cluster Kubernetes. Les contextes kube de cette machine ne concernent pas ce projet.
- **Docker** : pas de Docker, uniquement Apple container.
- **Git** : aucune commande git qui écrit, aucun push.
- **Cluster FDB partagé** : ne le reconfigure pas.
- **Code du dépôt** : ne modifie aucun fichier hors de tes tests de revue. Je déciderai des corrections.

## Rendu

Une liste de constats, du plus grave au moins grave. Chaque constat contient :

- **Gravité** :
  - `critique` : perte ou corruption de données, faille ;
  - `majeur` : comportement faux visible par un client, ou affirmation de doc fausse ;
  - `mineur`.
- **Où** : `fichier:ligne`.
- **Le défaut**, en une ou deux phrases.
- **Le scénario concret qui le déclenche** : entrées, ordre des événements, panne injectée, et le résultat faux obtenu.
- **La preuve** : le test que tu as écrit et son résultat, ou « raisonnement seulement » si tu n'as pas pu le reproduire.
- **Une piste de correction**, en une phrase.

Termine par :
- les affirmations des docs que tu as vérifiées et qui tiennent ;
- celles que tu n'as pas pu vérifier ;
- ce que tu n'as pas eu le temps de lire.
