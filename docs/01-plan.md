# Plan : l'API DynamoDB sur FoundationDB

Les décisions sont dans [00-decisions.md](00-decisions.md). Ce document explique l'état de l'art, les contraintes de FDB, l'architecture et les phases.

## 1. Ce qui existe déjà

| Projet | Langage, licence | État (déc. 2026) | Ce qu'on en tire |
|---|---|---|---|
| fdyno — fdyno.pages.dev | Go, MIT | Pré-release, v0.1.0-rc1 taguée, non publiée. Repo `pratikgajjar/fdyno` privé ou absent (`git ls-remote` : « Repository not found »). | Même cible que nous. Sa doc liste bien les pièges. Ses limites : items de 48 Ko max (aucun découpage), GSI asynchrones (ThrottlingException si retard > 5 s), pas de global tables, double application possible sur `commit_unknown_result`. |
| ExtendDB (AWS, mai 2026) | Rust, Apache-2.0 | Backends PostgreSQL/SQLite stables, MongoDB bêta, Cassandra expérimental. Pas de FDB. | ~1 200 tests (pytest via boto3, Java) lançables contre le vrai DynamoDB. Le trait de stockage est orienté opérations DynamoDB. Son moteur impose 4 shards de stream, un compteur de séquence, un TTL à 100 items/min. |
| ScyllaDB Alternator | C++, AGPL | Mature. | Suite `test/alternator` (Python), licence à vérifier avant usage. |
| Dynalite | JS, Apache-2.0 (npm 4.0.0) | Ancien, stable. | Grammaires PEG des expressions, base possible pour notre parseur (pas encore lues). |

## 2. Les fonctionnalités DynamoDB à couvrir

Par palier, du cœur vers la périphérie :

1. **Cœur** : CreateTable, DescribeTable, ListTables, UpdateTable, DeleteTable ; PutItem, GetItem, UpdateItem, DeleteItem avec ConditionExpression, UpdateExpression (SET, REMOVE, ADD, DELETE), ProjectionExpression, tous les ReturnValues ; Query, Scan (pages de 1 Mo, parallel scan, FilterExpression, LastEvaluatedKey) ; BatchGetItem (100), BatchWriteItem (25) ; ReturnConsumedCapacity ; items de 400 Ko ; types S, N, B, SS, NS, BS, BOOL, NULL, L, M.
2. **Index et transactions** : LSI (5), GSI (20) avec création/suppression en ligne ; TransactWriteItems et TransactGetItems (100 actions, 4 Mo, ClientRequestToken).
3. **Streams et TTL** : ListStreams, DescribeStream, GetShardIterator, GetRecords, les quatre StreamViewType, rétention 24 h ; UpdateTimeToLive, DescribeTimeToLive.
4. **Exploitation** : modes de capacité provisionné et à la demande, throttling, tags, DescribeLimits, deletion protection.
5. **Données** : CreateBackup, RestoreTableFromBackup, PITR (1 à 35 jours), ExportTableToPointInTime, ImportTable (S3) ; PartiQL (ExecuteStatement, BatchExecuteStatement, ExecuteTransaction).
6. **Multi-région** : global tables, MRSC (sync, GA juin 2025) puis MREC (multi-actif, last-writer-wins).

Hors périmètre en v1 : IAM complet (on fait SigV4 + droits par table/action ; réalisé : SigV4 seulement, `-auth sigv4` authentifie sans autoriser, §4.12), KMS, Contributor Insights, Kinesis destinations, DAX, warm throughput (accepté et ignoré).

## 3. Contraintes FoundationDB et ce qu'elles imposent

Source : doc officielle (known-limitations, developer-guide, configuration, performance).

| Limite | Conséquence |
|---|---|
| Valeur ≤ 100 000 octets | Les items jusqu'à 400 Ko sont découpés en morceaux de ~90 Ko sous la clé de l'item. Pareil pour les enregistrements de stream (deux images de 400 Ko). |
| Transaction ≤ 10 Mo (recommandé < 1 Mo) | BatchWriteItem (jusqu'à 10 Mo) est réparti sur plusieurs transactions : il n'est pas atomique dans DynamoDB non plus. TransactWriteItems (4 Mo) tient dans une seule. |
| Transaction ≤ 5 s, MVCC de 5 s | Scan, backfill de GSI, TTL, export : des jobs découpés en transactions courtes, avec point de reprise. Un export cohérent à un instant T passe par le backup FDB. Les suppressions en masse (table, GSI, purge de stream) n'en ont pas besoin : un `ClearRange` est une seule petite mutation, quelle que soit la quantité de données effacées (à confirmer par un test en P0). |
| Clé ≤ 10 Ko (< 1 Ko conseillé) | Clés DynamoDB : partition 2 048 octets, tri 1 024. Ça tient, index compris. |
| Concurrence optimiste ; la doc déconseille de modifier une clé plus de 10 à 100 fois/s | Écart assumé : DynamoDB accepte ~1 000 écritures/s par partition. Un item très mis à jour se dégrade par conflits. On le documente et on le mesure. |
| Une clé très lue plafonne vers ~100 k lectures/s | Au-dessus de DynamoDB (3 000 RCU par partition). Pas un problème. |
| `commit_unknown_result` | Conception d'idempotence explicite (§4.7). |
| Cluster testé jusqu'à ~500 processus et ~100 To | Plafond d'une cellule (§6). |
| Multi-région : un seul primaire en écriture, satellites synchrones, région distante asynchrone, deux régions au plus d'après la doc | Une approximation de MRSC, pas un équivalent. Rien pour MREC (§6). |

Changements de la 8.0 qui comptent pour nous :
- supprimés : tenants et metacluster, encryption at rest, throttling par quotas de tags, blob granules, parallel restore ;
- ajoutés, en expérimental : CDC natif, bulk dump/load par plage de clés intégré à backup/restore, `rangelock` ;
- restauration environ 2x plus rapide en 8.0.1 ;
- API version 800.

## 4. Architecture

```
SDK AWS (endpoint override)
        │
        ▼
   load balancer
        │
        ▼
 dynafdb-api × N        sans état : HTTP JSON 1.0, SigV4, expressions, capacité
   cache catalogue      invalidé par la clé de version de métadonnées
        │
        ▼
 FoundationDB           1 cluster en v1, N cellules en P6
        ▲
        │
 dynafdb-worker × M     jobs à bail : backfill GSI, TTL, purge streams,
                        suppression de tables, GC idempotence, backups
```

L'API passe à l'échelle en ajoutant des pods. Les workers aussi : chaque job est découpé en plages de clés, et chaque plage est prise par bail.

### 4.1 Espace de clés

Un répertoire par cellule via le directory layer. Chaque table a un identifiant interne (pas son nom), ce qui évite toute collision quand on supprime puis recrée une table du même nom.

```
catalog/
  ('t', name)                     → descripteur de table (schéma, index, TTL, streams, capacité, état)
  ('id', tableId)                 → name
  ('cred', accessKeyId)           → secret + droits
  ('job', jobId)                  → état du job, bail, progression
table/<tableId>/
  ('i', h32(pk), pk, sk, c)       → morceau c de l'item
  ('l', lsi, h32(pk), pk, lsk, sk)→ ∅                  (LSI)
  ('g', gsi, h32(gpk), gpk, gsk, pk, sk) → ∅           (GSI, pointeur)
  ('x', bucket, expiry, pk, sk)   → ∅                  (index TTL)
  ('s', gen, shard, versionstamp, c) → enregistrement de stream
  ('m', requestId)                → marqueur d'idempotence (+ horodatage)
  ('k', clientRequestToken)       → hash de la requête + résultat
```

- `h32` : 4 octets d'un hash stable de la clé de partition encodée. Un Query lit une seule plage `('i', h32(pk), pk, …)`. Un Scan à N segments découpe l'espace `h32` en N plages (DynamoDB accepte jusqu'à 1 000 000 segments, d'où 32 bits et pas 16).
- Les chaînes et binaires gardent l'ordre des octets, comme DynamoDB.
- Les nombres utilisent un encodage décimal qui préserve l'ordre : signe, exposant, chiffres de mantisse (38 chiffres de précision, exposant de -130 à +125). La tuple layer ne sait pas faire. Testé par propriétés contre `math/big` et contre le vrai DynamoDB.
- Une table supprimée passe en `DELETING`, puis un seul `ClearRange` efface sa plage. FDB libère l'espace disque en arrière-plan.

### 4.2 Valeur des items

- Codec binaire versionné (octet de version), attributs triés par nom.
- Les nombres sont stockés sous forme de texte normalisé dans la valeur, et encodés de façon ordonnée seulement dans les clés.
- La taille DynamoDB de l'item (noms + valeurs, selon les règles AWS) est calculée à l'écriture. Elle sert pour la limite de 400 Ko et pour la capacité.
- Un item de moins de ~90 Ko encodés tient dans un seul morceau `c = 0`. Au-delà, il est découpé en morceaux 0..n. Une lecture d'item est un `GetRange` sur le préfixe de l'item.

### 4.3 Chemin d'écriture (PutItem, UpdateItem, DeleteItem)

Une seule transaction FDB :

1. lire l'item actuel (pose un conflit de lecture sur sa clé) ;
2. évaluer la ConditionExpression ;
3. calculer le nouvel item (UpdateExpression) ;
4. écrire les morceaux, effacer les morceaux en trop ;
5. calculer le diff des entrées LSI, GSI et TTL, puis les écrire ou les effacer ;
6. si le stream est actif, écrire l'enregistrement avec `SetVersionstampedKey` ;
7. si la requête n'est pas idempotente, écrire le marqueur `('m', requestId)` ;
8. commit.

### 4.4 Chemin de lecture

- GetItem : une lecture de plage. ConsistentRead true ou false donnent le même résultat, puisque FDB lit toujours la dernière version validée. On renvoie la capacité RCU selon le mode demandé.
- Query : une plage, filtrage après lecture, coupure à 1 Mo lu (avant filtre, comme DynamoDB), `LastEvaluatedKey`.
- Query sur un GSI : lecture de la plage d'index, puis lectures parallèles des items de base dans la même transaction.
- Scan : une transaction par page, en snapshot read. Pas de cohérence d'ensemble entre les pages, comme DynamoDB.
- Comme DynamoDB, un item expiré mais pas encore supprimé par le TTL reste visible.

### 4.5 Index secondaires

- LSI et GSI sont maintenus dans la transaction de l'item.
- GSI : on ne stocke qu'un pointeur. Projections KEYS_ONLY, INCLUDE et ALL sont toutes servies en relisant l'item de base. Si la latence des Query sur GSI pose problème, on pourra matérialiser les projections INCLUDE de petite taille.
- Création en ligne d'un GSI :
  1. l'index passe en `CREATING` (écriture seule) : toute nouvelle écriture le maintient déjà ;
  2. un job parcourt la table par plages et écrit les entrées manquantes ; chaque plage lit les items qu'elle indexe, donc pose des conflits de lecture, ce qui la rend correcte face aux écritures concurrentes ;
  3. à la fin, l'index passe en `ACTIVE`.
- Suppression : `DELETING`, puis un `ClearRange` sur la plage de l'index.

### 4.6 Streams

- Clé `('s', gen, shard, versionstamp, c)`. Shard = `hash(pk) % N`.
- Le versionstamp de la tuple layer fait 12 octets : 10 octets fixés au commit, communs à toute la transaction, plus 2 octets de « user version » qu'on choisit. On y met l'index du record dans la transaction. Sans ça, un TransactWriteItems qui touche deux items du même shard produirait deux numéros de séquence identiques.
- Le numéro de séquence DynamoDB est ces 12 octets écrits en décimal (≤ 29 chiffres, DynamoDB en tolère 40).
- Ordre garanti par item, comme DynamoDB. Pas d'ordre entre shards.
- Un changement de N crée une nouvelle génération : les shards de l'ancienne sont fermés, et les nouveaux déclarent leur parent. C'est ce que KCL attend.
- Chaque shard écrit à la fin de sa plage : un shard = un point chaud. N borne donc le débit d'écriture du stream. Un job mesure le débit par shard et double N au-delà d'un seuil.
- Purge : chaque enregistrement porte son horodatage. Pour chaque shard, un job trouve le premier versionstamp de moins de 24 h (recherche dans la plage), puis efface tout ce qui précède avec un seul `ClearRange`. `TrimmedDataAccessException` si un itérateur pointe avant la purge.
- Plus tard : comparer avec le CDC natif de FDB 8.0 quand il sortira de l'expérimental.

### 4.7 Idempotence

- Toute requête non idempotente (ADD, put conditionnel, update avec condition) reçoit un `requestId` généré hors de la boucle de retry. Son marqueur est écrit dans la même transaction. Depuis D20, toute écriture d'item en a un, Put et Delete sans condition compris : leur rejeu pouvait effacer l'écriture d'un autre client.
- Le marqueur contient aussi la réponse à renvoyer (ReturnValues, ConsumedCapacity). Relire l'item ne suffirait pas : un autre écrivain a pu le modifier entre-temps, et on renverrait son état pour `ALL_OLD` ou `UPDATED_*`.
- Sur `commit_unknown_result`, on relit le marqueur. S'il existe, la requête a été appliquée : on renvoie la réponse qu'il contient. Sinon, on rejoue.
- Limite : cela couvre les rejeux du serveur, pas ceux du client. Une requête dont le budget de retry s'épuise après une tentative qui a pu commiter répond 503, que le SDK renvoie comme une nouvelle requête (nouveau marqueur) : un `ADD` peut alors s'appliquer deux fois. Seuls TransactWriteItems et ExecuteTransaction avec `ClientRequestToken` (rempli d'office par aws-sdk-go-v2) en sont protégés (D11).
- Les marqueurs sont effacés après quelques minutes par un job.
- TransactWriteItems avec `ClientRequestToken` : hash de la requête et résultat gardés 10 min ; un même token avec un contenu différent renvoie `IdempotentParameterMismatchException`.
- À évaluer en parallèle : l'« automatic idempotency » de FDB (expérimentale).

### 4.8 TTL

- L'index `('x', bucket, expiry, pk, sk)` est maintenu à l'écriture quand l'attribut TTL est un nombre.
- Le bucket (par exemple `h32(pk) % 64`) évite qu'un seul point chaud reçoive toutes les écritures d'index.
- Les workers prennent des buckets par bail et suppriment par lots de transactions courtes. Le débit grandit avec le nombre de workers.
- Chaque suppression produit un enregistrement REMOVE avec `userIdentity = {type: Service, principalId: dynamodb.amazonaws.com}`.

### 4.9 Capacité et throttling

- RCU et WCU calculées exactement (4 Ko et 1 Ko, demi-unité pour les lectures éventuellement cohérentes, double pour les transactions), renvoyées dans `ConsumedCapacity`.
- Mode provisionné : un token bucket par table. Chaque pod API reçoit une part du débit, recalculée à partir du nombre de pods vivants (heartbeat dans FDB). C'est approximatif, comme l'adaptive capacity de DynamoDB.
- Mode à la demande : seules les limites de compte s'appliquent.
- Le ratekeeper de FDB protège le cluster de son côté.

### 4.10 Catalogue et métadonnées

- Descripteurs de table dans `catalog/`, avec un numéro de version.
- Les pods API les gardent en cache. Chaque transaction lit la clé de version de métadonnées de FDB (`\xff/metadataVersion`, à vérifier sur 7.4 et 8.0) et recharge le cache si elle a bougé.
- Les opérations de plan de contrôle (CreateTable, UpdateTable) passent les tables par les états `CREATING`, `UPDATING`, `ACTIVE`, comme DynamoDB.

### 4.11 Jobs de fond

Un seul framework sert à tout :

- un job est découpé en plages, chaque plage est prise par bail (expiration fondée sur le temps, renouvelée) ;
- chaque pas tient dans une transaction de moins de 5 s et enregistre sa progression ;
- un worker qui meurt perd son bail, et un autre reprend à la dernière progression.

Il sert pour : backfill de GSI, TTL, purge de stream (recherche du point de coupure), GC des marqueurs, backups et exports. Les suppressions de table et de GSI sont un `ClearRange` déclenché par le plan de contrôle.

### 4.12 Sécurité

- SigV4 vérifié sur chaque requête. Les clés d'accès sont stockées dans `catalog/` avec des droits par table et par action. Réalisé autrement : clés dans le catalogue (`dynafdbctl keys`), signatures de portée `-region` seulement, `X-Amz-Target` signé obligatoirement ; aucun droit par table ni par action : `-auth sigv4` authentifie sans autoriser, toute clé valide a tous les droits sur tout ce que sert le processus ([ops.md](ops.md), « Authentification »).
- Les ARN sont synthétisés : `arn:aws:dynamodb:<region>:<account>:table/<name>`, une région et un compte configurés par déploiement.
- TLS en entrée. FDB n'est pas une frontière de sécurité : seul le réseau interne y accède, avec TLS entre processus FDB.

## 5. Organisation du code (Go)

```
cmd/
  dynafdb-api/        serveur HTTP
  dynafdb-worker/     jobs de fond
  dynafdbctl/         admin (clés, cellules, état)
internal/
  protocol/           routage X-Amz-Target, JSON, erreurs AWS, SigV4
  types/              AttributeValue, codec des items, calcul de taille
  number/             décimal DynamoDB, encodage ordonné
  expr/               lexer, parseur, évaluateur (condition, update, projection, key condition)
  keys/               espace de clés, h32, découpage en morceaux
  catalog/            descripteurs, cache, versions
  engine/             item, query, scan, batch, transact
  index/              LSI, GSI, backfill
  streams/            écriture, lecture, itérateurs, générations
  ttl/
  jobs/               baux, plages, progression
  capacity/           calcul RCU/WCU, token buckets
  idem/               marqueurs, ClientRequestToken
  backup/             (P5)
  partiql/            (P5)
test/
  conformance/        suites pytest (ExtendDB + nôtres) via boto3
  differential/       même requête sur DynamoDB Local / vrai DynamoDB et sur nous, diff des réponses
  linearizability/    historiques vérifiés avec Porcupine
  faults/             injection de pannes
deploy/
  docker-compose.yml  FDB + api + worker en local
  k8s/                fdb-kubernetes-operator + manifests
```

## 6. Passage à l'échelle

- **Couche API et workers** : sans état, on ajoute des pods.
- **Un cluster FDB (une cellule)** : quasi linéaire jusqu'à ~500 processus et ~100 To, d'après la doc. Le benchmark officiel annonce 8,2 M ops/s, sur du matériel ancien : à remesurer chez nous.
- **Au-delà (P6) : des cellules.**
  - Un service de placement associe chaque table à une cellule. Il est stocké dans un petit cluster FDB global, et les pods API le gardent en cache.
  - Migration d'une table entre cellules : copie par plages, rattrapage via le stream, `rangelock` sur la source, bascule du placement. Réalisé autrement (D19) : rattrapage par le journal de `internal/backup` (le stream utilisateur peut être absent ou en `KEYS_ONLY`), fence logique sur le descripteur (FDB 7.4.8 n'a pas de verrou de plage utilisable).
  - Limite assumée : une table ne dépasse pas une cellule.
- **Global tables (P6)** :
  - MRSC, en approximation : configuration multi-région de FDB (satellites synchrones, une région primaire en écriture). Les écritures des autres régions sont relayées vers le primaire. Écarts avec DynamoDB : FDB documente deux régions au plus, la région distante est asynchrone, et une lecture fortement cohérente depuis une région secondaire doit aller au primaire. Le mode MRSC d'AWS repose sur trois régions (ou deux plus un témoin) avec lectures fortement cohérentes partout.
  - MREC : une cellule par région et un réplicateur qui lit nos streams. Horloges hybrides (HLC) et last-writer-wins par item, tombstones pour les suppressions. C'est le chantier le plus lourd du projet. Réalisé (D22) avec une boîte d'envoi de clés propre à la réplication plutôt que les streams, et l'API HMAC entre régions de D18.
  - MRSC réalisé selon l'approximation ci-dessus (D17, D18) : une cellule FDB multi-région servie depuis deux régions, un témoin sans déploiement.

## 7. Tests

| Type | Outil | Quand |
|---|---|---|
| Unitaires et propriétés | `testing`, `rapid` | Dès P0 (encodage des nombres, codec, expressions) |
| Conformance boîte noire | Les tests pytest d'ExtendDB qui passent contre le vrai DynamoDB (`--real-dynamodb`), plus les nôtres, via boto3 | Dès P1, en CI |
| Différentiel | Harnais Go : chaque requête part vers DynamoDB Local en CI, ou vers le vrai DynamoDB à la demande, et vers nous ; réponses normalisées puis comparées. En cas de désaccord, le vrai DynamoDB tranche | Dès P1 |
| Clients réels | boto3, aws-sdk-go-v2, SDK JS v3, Java v2 Enhanced Client, ElectroDB, PynamoDB, KCL pour les streams | P1 à P3 |
| Linéarisabilité | Porcupine sur les écritures conditionnelles et les transactions | P2 |
| Pannes | Kill de processus FDB, partitions réseau (toxiproxy ou Chaos Mesh), `commit_unknown_result` injecté par un wrapper du client après un vrai commit | P2 à P4 |
| Charge | YCSB (binding DynamoDB) | P4 |

## 8. Phases

Tailles relatives : S (quelques jours), M (1 à 3 semaines), L (plus d'un mois).

### P0 — Fondations

- [x] S — Repo Go, environnement de dev FDB 7.4 (Apple container, pas docker-compose). Pas encore de CI.
- [ ] S — Monter un cluster 8.0.1 de test et vérifier les bindings Go en API 740 et 800.
- [ ] S — Mesurer un `ClearRange` sur quelques Go de données (taille de transaction, latence, récupération de l'espace disque).
- [x] M — `number` : décimal DynamoDB, normalisation, encodage ordonné, tests de propriétés.
- [x] M — `types` : AttributeValue, codec versionné, calcul de taille AWS.
- [x] S — `keys` : espace de clés, h32, découpage en morceaux.
- [x] S — `catalog` : descripteurs, cache, versions.
- [x] M — Harnais de conformité et différentiel branché sur DynamoDB Local.

Sortie : l'encodage des nombres trie exactement comme DynamoDB sur 1 M de cas générés ; le harnais tourne en CI.

État : encodage vérifié sur les goldens de DynamoDB Local et en tests de propriétés ; pas de CI, 8.0.1 et la mesure de `ClearRange` restent à faire.

### P1 — Cœur

- [x] M — `protocol` : routage, erreurs AWS exactes (type et message), SigV4.
- [x] L — `expr` : les quatre grammaires, évaluateur, placeholders `#name` et `:value`, messages de validation identiques à DynamoDB.
- [x] M — Plan de contrôle : CreateTable, DescribeTable, ListTables, UpdateTable, DeleteTable.
- [x] M — Put, Get, Update, Delete, ReturnValues, items de 400 Ko.
- [x] M — Query, Scan, parallel scan, pagination, filtres, projections.
- [x] S — BatchGetItem, BatchWriteItem, UnprocessedItems.
- [x] S — ConsumedCapacity calculée.

Sortie : les suites cœur d'ExtendDB passent ; boto3, SDK Go et SDK JS font un CRUD + Query complet sans changement de code.

État : boto3 et aws-sdk-go-v2 testés ; SDK JS non testé. Suites : 3 979 / 5 895 tests de référence passent (vérification P4 du 21/12/2026 ; 3 754 avant les clés de GSI multi-attributs), 5 895 / 5 895 à la vérification P5 du 22/12/2026. Sur les 1 916 échecs de P4, 1 747 sont dans les fichiers `test_partiql_*` et 117 autres tombent sur une opération non implémentée (PartiQL surtout, P5) ; il en reste 52.

### P2 — Index et transactions

- [x] M — LSI.
- [x] L — GSI synchrones, framework de jobs, backfill en ligne, suppression.
- [x] M — TransactWriteItems, TransactGetItems, CancellationReasons.
- [x] M — Idempotence : marqueurs, ClientRequestToken, GC.

Sortie : Porcupine ne trouve aucune violation sur 10 000 historiques avec pannes injectées ; un GSI créé sur une table en charge reste exact.

État : critère tenu le 22/12/2026, avec un vérificateur maison plutôt que Porcupine (même algorithme, Wing & Gong avec mémoïsation de Lowe, sans dépendance) : `test/linearizability`, 10 000 historiques de 3 clients concurrents × 6 opérations sur 3 items d'une table à GSI (GetItem, TransactGetItems, Query du GSI, PutItem, UpdateItem conditionnel, ADD, TransactWriteItems avec ConditionCheck, virements avec ou sans ClientRequestToken), fautes injectées (commit_unknown_result après un vrai commit, conflits, timeout après commit, nouvelles transactions, budget de retry épuisé qui laisse le client sans réponse) : 0 violation, 180 000 opérations gardées dont 32 396 conditions refusées et 1 304 écritures à l'issue inconnue côté client, 36 s avec `-race` (10 834 commit_unknown_result, 5 447 conflits, 3 674 timeouts après commit, 3 509 nouvelles transactions injectés). Le premier passage a trouvé une vraie violation : un Put ou un Delete sans condition (et un groupe de BatchWriteItem), rejoué après commit_unknown_result, pouvait effacer l'écriture d'un autre client faite entre-temps ; corrigé par un marqueur sur toute écriture (D20, coût dans le bruit de mesure). Le témoin négatif (transaction écrite en deux Put séparés) est détecté dans 142 historiques sur 200. Limites : les fautes sont injectées dans le client FDB (`fdbx.Faults`), pas par des pannes de processus ou de réseau ; le GSI est lu comme fortement cohérent (il l'est chez nous, D6, pas sur DynamoDB). Conformité refaite après ce changement (binaire final, `-auth signed`, cellule vide, référence Local du 21/12) : 5 895 / 5 895, aucune ligne ERROR. Le GSI créé sous écritures concurrentes est exact (test). Les clés de GSI multi-attributs (jusqu'à 4 HASH + 4 RANGE, 225 tests de référence) ont été ajoutées en P4. Ajout après la revue du 22/12/2026 : ce mélange n'avait pas de BatchWriteItem ; il en a désormais (1 à 3 requêtes, une sur huit en deux groupes grâce à des items de remplissage, une sur quatre avec un commit_unknown_result et un budget épuisé ciblés) : une requête traitée a pris effet pendant l'appel, une requête de `UnprocessedItems` ne doit pas avoir pris effet, celles d'un appel en erreur ont un effet inconnu. Contre le moteur d'avant la correction C6 (`batch.go` du commit 88fe40c, `go test -overlay`), échec en 4 à 20 historiques (5 passes, mesuré pendant la revue, non refait) ; sur le moteur corrigé : 0 violation sur 10 000 historiques `-race` (16 242 appels, 2 087 en deux groupes, 89 s ; `test/linearizability/doc.go`). Limites inchangées : fautes injectées dans le client FDB, niveau moteur seulement (pas de HTTP ni de routeur `-cells`).

### P3 — Streams et TTL

- [x] L — Streams : écriture, itérateurs, générations, split auto, purge.
- [x] M — TTL : index par buckets, balayeurs, enregistrements REMOVE.

Sortie : un consommateur KCL tourne 24 h sous charge sans trou ni doublon hors rejeu normal ; la purge suit le rythme sur cette durée.

État : vrai consommateur KCL testé le 22/12/2026 (KCL 1.14.9 + DynamoDB Streams Kinesis Adapter 1.6.1, `test/streams/soak.sh`, doc `test/streams/README.md`) : 30 min sous charge croissante (100, 300 puis 600 écritures/s, 200 clés, serveur `-stream-split-threshold 1200 -stream-retention 10m -throttle=off`), 599 940 écritures acquittées, 599 940 enregistrements lus, 0 trou, 0 rejeu, 0 doublon, 0 désordre par clé ; 4 splits pendant la lecture (4 → 8 → 16 → 32 → 64 shards, 124 shards lus, 60 fins de shard TERMINATE suivies du démarrage des enfants) ; les générations fermées ont été purgées après 10 min (DescribeStream n'en montre plus que 2 à la fin) et `dynafdb_stream_purge_backlog_seconds` est resté à 0 sur les 25 relevés. Non tenu : le test de 24 h (le script le lance avec `DURATION=86400`, rien n'a tourné aussi longtemps), la purge à la rétention par défaut de 24 h, un consommateur qui redémarre ou plusieurs workers KCL (pas de rejeu observé, donc la règle « hors rejeu normal » n'est pas exercée), le throttling de la table de baux de KCL (serveur sans throttling). Écart corrigé en P5 : après DeleteTable, le stream reste lisible 24 h, DISABLED, comme sur DynamoDB (enregistrements rangés hors de l'espace de la table) ; une table créée avant ce changement perd encore les siens au DeleteTable.

### P4 — Exploitation et charge

- [x] M — Robustesse : retries FDB sans 500 sous contention, opérations de contrôle idempotentes (UpdateTable, split de stream), point d'interception commun aux handlers.
- [x] M — Clés de GSI multi-attributs (jusqu'à 4 HASH + 4 RANGE).
- [x] M — Throttling RCU/WCU, modes provisionné et à la demande.
- [x] M — Métriques Prometheus, export de `status json` FDB.
- [ ] M — Traces OpenTelemetry (exporteur OTLP/HTTP écrit, jamais reçu par un vrai collecteur).
- [ ] M — Déploiement k8s (fdb-kubernetes-operator), HPA sur l'API.
- [ ] M — Campagne YCSB : courbe débit / latence p99 en fonction du nombre de pods et de processus FDB ; mesure de l'écart sur les items chauds.

Sortie : courbe de passage à l'échelle publiée dans `docs/`, avec ses limites.

État (vérification du 21/12/2026) : tous les tests Go passent avec `-race` (trois passages de suite), le différentiel contre DynamoDB Local compris. Suites externes : 3 979 / 5 895 tests de référence passent (3 754 avant), aucune régression test par test ; les 225 gagnés sont les clés de GSI multi-attributs. Il reste 1 916 échecs : 1 747 dans les fichiers `test_partiql_*`, 117 autres sur une opération non implémentée (PartiQL surtout, P5), et 52 autres (ordre des validations dans les transactions, numéros de séquence de stream, messages de `SerializationException`…). Pendant ce passage, aucune réponse 5xx, aucun budget de retry épuisé, aucune ligne ERROR dans le journal, pour 33 000 conflits FDB réessayés. `test/smoke.py` : aucun écart avec Local. Throttling vérifié par les tests et sur le binaire (`-throttle=on`, table à 1 WCU : refus `ProvisionedThroughputExceededException` comptés dans les métriques, capacité consommée enregistrée) ; ses messages et choix d'erreurs, comme le 503 du budget de retry, ne sont pas vérifiés contre le vrai service (Local ne throttle pas). k8s : rien de déployé ; d'après le rapport de l'agent ops (non revérifié ici), chart et manifestes validés hors ligne seulement (kubeconform, `helm template`). Charge : la campagne n'a tourné que dans le conteneur de dev, sur un seul Mac ([04-bench.md](04-bench.md)) : la courbe de passage à l'échelle sur un vrai cluster, qui est la sortie de P4, reste à faire. Ce que la campagne a montré : un processus API plafonne vers 20 000 lectures/s (cause probable : le thread réseau du client FDB, non démontrée), et un item chaud tient environ 500 à 580 `ADD`/s.

### P5 — Données

- [x] L — Backup à la demande, PITR, restauration vers une nouvelle table (Q4 tranchée par défaut par D14, à confirmer).
- [x] M — Export et import S3.
- [x] L — PartiQL.

État (vérification du 22/12/2026) : tous les tests Go passent avec `-race` (trois passages de suite sur l'arbre final), `go mod tidy` ne change rien. Suites externes : 5 895 / 5 895 tests de référence passent (3 979 avant P5), aucune régression test par test, serveur `-auth signed -throttle=off` sur la cellule `p5verify` vidée de ses tables, référence Local du 21/12 réutilisée (mêmes suites figées) ; par suite : alternator 631/631, extenddb 4 618/4 618 (dont 1 756 dans `test_partiql_*`), extenddb-py 646/646. Les 1 916 gagnés : 1 747 dans `test_partiql_*`, 169 ailleurs (dont 50 dans `test_unordered_type_comparisons`, 15 `test_list_index_range`, 13 `test_transact_token_return_fields`, 12 `test_attribute_name_limit_on_update`, puis ordre des validations des transactions, numéros de séquence de stream, tailles d'expressions, `-auth signed` pour les 7 de `test_syntax_fault_message`). Aucune réponse 5xx, aucun budget de retry épuisé, aucune ligne ERROR pour environ 33 000 conflits FDB réessayés. `test/smoke.py` : aucun écart avec Local. Il ne reste dans `unimplemented.go` que 18 opérations (global tables, P6 ; Kinesis, Contributor Insights, resource policies, hors périmètre).

Ce qui n'est vérifié que chez nous : DynamoDB Local n'implémente ni les backups, ni PITR, ni l'export et l'import (`UnknownOperationException`, revérifié le 22/12/2026), et le vrai service n'est pas accessible. Leurs messages viennent des mesures de la suite ExtendDB sur le vrai service ou du modèle d'API et de la doc AWS (non vérifiés, détail dans `internal/backup/doc.go` et `internal/export/doc.go`). Preuves : les tests Go (coupe transactionnelle, restaurations exactes sous écritures concurrentes, S3 en mémoire), `test/backup/scenario.py` et `test/export/scenario.py` (S3 versitygw, pas AWS S3 ; tables comparées à une table de Local), la suite ExtendDB `test_backup_restore_fidelity` lancée à la main : 164 / 187 (écarts expliqués dans `internal/backup/doc.go`). PartiQL : les 1 756 tests de référence passent ; des 2 750 tests `test_partiql_*` que Local ne passe pas, 468 ne passent pas non plus chez nous : ils décrivent des comportements du vrai service que nous ne reproduisons pas (ordre de visite et pagination, chevauchements de conditions sur la clé de tri, conversion des Parameters, raisons détaillées).

Limites connues : coût d'une restauration PITR mesuré seulement jusqu'à 1 Go de base et 100 Mo de réécritures (38 à 45 s ; mesures de l'agent backup dans [00-decisions.md](00-decisions.md), non refaites à cette vérification), alors qu'elle rejoue jusqu'à `RecoveryPeriodInDays` d'images complètes ; calcul de la coupe (au moins 2 × CutMargin de journal par shard en une transaction de 5 s) non testé sur une table très chaude ; un TransactWriteItems ou un ExecuteTransaction dont le payload tient dans 4 Mo mais dont la transaction FDB dépasse 10 Mo est relancé une fois quand ce sont les images avant d'un backup à la demande en cours, journalisées alors à part, et réussit (`TestReviewDeletesDuringBackupExceedTxLimit`, `TestTransactTailPastTxLimit`) ; sinon (images des streams `NEW_AND_OLD_IMAGES`, Updates qui réécrivent de gros items), ou s'il reste trop gros, il répond ValidationException « Transaction payload size cannot exceed 4MB. Payload Size: <octets de la transaction> » sans rien appliquer, là où le vrai service l'accepte (déduit de sa limite de 4 Mo, non vérifié ; `TestTransactTooLargeWithStream`) ; BatchWriteItem coupe le groupe ; avant la revue du 22/12/2026, ces transactions répondaient 500 ; reste une 500 si une tentative après la première, sous la limite d'après sa taille approchée, voit encore son commit refusé (`internal/txn/doc.go`) ; chemin d'échec d'un job de backup ou de restauration ajouté depuis (D21 : backup DELETED, cible supprimée, épingle levée, copie de base PITR relancée, au passage suivant de la maintenance ; un export ou un import dont un job échoue finit FAILED) ; pas de backup système de 35 jours après DeleteTable d'une table PITR ; export : FilterSpecification refusée ; PartiQL : une page de 10 lectures par clé peut renvoyer environ 10 Mo ; `Call.Tables()` voit depuis les tables des instructions (throttling et métriques par table, tests `TestThrottlePartiQLHTTP` et `TestThrottledPartiQLLabels`, réponses d'erreur non vérifiées contre le vrai service), et `internal/partiql/exec` a ses propres tests (transactions, comptage des batchs, ORDER BY) qui ne dépendent pas de `tmp/`.

### P6 — Cellules et multi-région

- [x] L — Service de placement, migration de table entre cellules (D16, D19).
- [x] L — Global tables MRSC, en approximation sur un cluster FDB multi-région (D17, D18).
- [x] L — Global tables MREC (D22).
- [ ] M — Conversion en STRONG d'une table non vide (il faudrait passer par la migration ; refusée aujourd'hui).
- [ ] S — Synchronisation entre régions des réglages partagés par `UpdateTable` (GSI, capacité, TTL : CP13).
- [ ] S — Attributs `aws:rep:*` et double enregistrement de flux des global tables 2017 (CP22).
- [ ] M — Global tables avec `-cells` (refusées aujourd'hui).

État (vérification du 22/12/2026, agent verify6) : `gofmt`, `go vet ./...` propres, `go mod tidy` sans changement ; `go test -race -count=1 ./...` vert trois fois de suite sur l'arbre final (34 paquets, 448 tests de premier niveau ; 17 tests sautés derrière une variable d'environnement : labo multi-région, mesures, prototype `fdbbackup`, précision du throttling ; plus 7 sous-cas des goldens SigV4 et protocole sautés exprès, écarts voulus), plus les tests à plusieurs clusters (`internal/placement` et `internal/migrate` sur deux clusters FDB, `internal/mrec` sur trois). Conformité, une cellule, serveur frais `-auth signed -throttle=off` : 5 895 / 5 895, aucune régression test par test, aucun échec au premier essai, aucune 5xx, aucune ligne ERROR, 33 396 conflits FDB réessayés. Deux cellules sur deux clusters FDB (le cluster partagé et un cluster ssd d'un processus), `-placement-policy round-robin -placement-colocate none`, pendant qu'une boucle déplaçait des tables prises au hasard (`dynafdbctl tables migrate -wait`) : 5 892 / 5 895 ; les 3 écarts sont les transactions de `test_transact_capacity_order` sur trois tables placées dans deux cellules, refusées comme prévu (D16), et le restent sans la boucle ; aucune 5xx, aucun budget de retry épuisé, aucune ligne WARN ou ERROR. La boucle (lancée à la main par l'agent verify6 : aucun script du dépôt ne la refait, chiffres non reproduits depuis) a fait 120 déplacements pendant la passe : 104 finis (tables de tests vivantes, jusqu'à 12 allers-retours pour une même table, 119 335 items copiés en tout, fence p50 19 ms, p90 32 ms, max 104 ms), 16 refusés : 8 « table not found » (table déjà supprimée par le test, ou pas encore créée) et 8 « the table's placement changed during the move » (au fence, l'entrée de l'annuaire avait disparu ou changé d'époque : probablement la table supprimée, ou supprimée et recréée, par le test pendant la copie). Avec la co-localisation par défaut (`account`), les 172 tests de référence des fichiers `test_transact*` passent sur deux cellules. Scénarios rejoués : `test/smoke.py` (0 écart avec Local), `test/backup/scenario.py`, `test/export/scenario.py` (S3 versitygw), `spec_probe.py --compare` (0 écart inattendu, mode par défaut) ; MRSC (`mrsc_scenario.py --failover`, deux passes, labo `dev-mr -layout compact`) : 0 lecture forte périmée sur 2 × 200 tours croisés, 50/50 conditions concurrentes avec un seul gagnant, dc1 tué : 0 écriture acquittée perdue (19 246 à 22 329 par écrivain et par passe), 5,1 à 5,5 s sans réponse puis reprise, rebascule vers dc1 en 12,5 et 17,6 s sans blocage, aucune erreur vue par les clients ; MREC sur trois régions (`go run ./test/mrec`, trois clusters FDB ; vérificateur de l'époque : signature v1, toute réponse autre que 200 comptée comme « région arrêtée », succès même sans audit ; chiffres à refaire avec le vérificateur et les serveurs actuels) : sept passes de 20 à 60 s, dont deux avec une région tuée puis relancée, convergence 13 à 259 ms après la dernière écriture, chaque item égal à l'écriture d'estampille maximale parmi 69 000 à 204 000 écritures, délai de réplication vu par un client p50 18 à 27 ms, p99 94 à 351 ms. Corrigé pendant la vérification : le vérificateur MREC comptait comme écritures perdues ses propres erreurs de connexion (ports éphémères de l'hôte épuisés), détail dans [dev.md](dev.md). Revue critique du même jour (`docs/review-prompt.md`) : ses corrections (lot BatchWriteItem à l'issue inconnue, rejeu d'un lot coupé par le fence, PITR, signature v2 entre régions, chemin d'échec des jobs, port d'admin, entre autres) ont chacune un test Go qui échouait avant elle (les `*_review_test.go` de la revue et ceux des agents de correction) ; les chiffres de ce paragraphe (`go test -race` trois fois vert, 34 paquets, 448 tests, conformité, scénarios, `test/mrec` sur binaires) sont ceux de l'arbre d'avant la revue et n'ont pas été refaits sur l'arbre corrigé.

Ce qui n'est vérifié que chez nous : tout tourne sur un seul Mac, dans un seul conteneur de 6 CPU, en boucle locale. Aucune vraie latence WAN : les régions MRSC et MREC sont des processus voisins, les latences et délais ci-dessus ne disent rien d'un vrai déploiement entre régions (estimation, non mesurée : [multi-region.md](multi-region.md)). Le vrai DynamoDB n'est pas accessible et DynamoDB Local n'a ni cellules ni global tables : messages, ordre des validations et comportements des global tables sont les nôtres, d'après la doc AWS (non vérifiés), et le refus D16 n'existe pas chez AWS. Le labo MRSC de cette vérification a un processus par DC (5 ports) ; les mesures de D17 et D18 ont été faites sur la topologie complète (neuf processus), non refaite ici, ni les expériences `test/multiregion` (`MR_LAB`). La rebascule bloquée 3 fois sur 10 vue par l'agent mrlab ne s'est pas produite sur nos deux passes, sa cause reste inconnue. Rien n'a été déployé sur Kubernetes.

Limites connues : pendant le fence d'une migration, une instruction de `BatchExecuteStatement` sur la table reçoit `ResourceNotFoundException` et `ListTables` l'omet ; (corrigé après la revue du 22/12/2026 : un `BatchWriteItem` de plusieurs transactions coupé par le fence n'est plus rejoué en entier dans la cible, ses groupes validés comptent traités et le reste revient dans `UnprocessedItems`, `TestMoveBatchesUnderLoad`) ; le nombre de tours de rattrapage est borné sans borne sur le retard (fenêtre qui grandit pour une table très écrite) et la copie n'a pas de limite de débit ; MREC : pas d'anti-entropie, pas de sortie automatique d'un réplica injoignable, pierres tombales ramassées après un horizon fixe (résurrection possible au-delà), horloge HLC sans borne sur un pair en avance, suppression d'un item absent non répliquée (elle perd contre un put concurrent, même plus ancien), création d'un réplica qui reprend une table du même groupe laissée dans sa région par une tentative échouée (un item supprimé depuis ailleurs y reste) ; API entre régions : un pair configuré qui connaît l'ID d'un groupe est cru pour create-replica, put-state, delete-replica et les applications MREC ; les en-têtes sont vérifiés avant de lire le corps, mais ils sont publics : un appelant sans le secret peut encore faire lire 16 Mio avant la vérification du HMAC ; MRSC : deux régions de données au plus, une seule écrit, une lecture forte depuis l'autre région paie un aller-retour WAN, perte de la région active entière = reprise manuelle avec perte (RPO > 0). Détails dans les `doc.go` de `placement`, `migrate`, `globaltables`, `mrec`, et dans [global-tables.md](global-tables.md).

## 9. Risques

| Risque | Ce qu'on fait |
|---|---|
| Items très écrits (> 100 écritures/s sur une même clé) : conflits | Mesure en P4, écart documenté. Piste : regrouper les écritures concurrentes sur une même clé dans le pod API avant le commit. |
| Débit des streams borné par le nombre de shards | Split auto mesuré, test de 24 h en P3. La purge, elle, coûte un `ClearRange` par shard. |
| Longue traîne de compatibilité (messages d'erreur exacts, cas limites des expressions) | Différentiel systématique contre DynamoDB, dès P1. |
| Exploitation de FDB en production (upgrades, multi-région) | Opérateur k8s, runbooks écrits au fil des phases. |
| 8.0 instable ou chemin d'upgrade flou | On reste sur 7.4 tant que la 8.0 n'a pas fait ses preuves sur notre cluster de test. |
| Latence p99 liée au GC Go | Mesure en P4 ; réglage de `GOGC` et `GOMEMLIMIT`, pools de buffers sur le codec. |

## 10. Sources

- fdyno : https://fdyno.pages.dev/ (compatibility, internals, limits, streams, backup-restore, global-tables)
- ExtendDB : https://github.com/ExtendDB/extenddb, `docs/manuals/01-architecture-guide.md`, `crates/storage/src/lib.rs`, `docs/differences-from-dynamodb.md` ; annonce https://aws.amazon.com/about-aws/whats-new/2026/05/aws-extenddb-dynamodb/
- FDB : https://apple.github.io/foundationdb/known-limitations.html, developer-guide.html, configuration.html, performance.html, backups.html, release-notes/release-notes-800.html ; https://github.com/apple/foundationdb/releases
- DynamoDB : https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/global-tables-mrsc.html, warm-throughput.html
- Alternator : https://docs.scylladb.com/manual/master/alternator/alternator.md
