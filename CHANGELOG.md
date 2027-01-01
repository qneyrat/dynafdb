# Changements

Versions selon [SemVer](https://semver.org/lang/fr/). Un changement du format des données (`dynafdb_build_info{format}`) impose une version majeure et sa procédure de migration.

## 1.0.0 (à venir)

Première version. Une région, une cellule, un cluster FoundationDB 7.4, sur Kubernetes.

À savoir en venant d'une version de développement :

- `-auth` vaut `sigv4` par défaut ; `none` et `signed` demandent `-insecure` hors de la boucle locale.
- Les clés d'accès ont des droits. Celles qui existaient n'en ont aucun : `dynafdbctl keys rights <clé> -allow ...` ou `-admin`.
- `dynafdbctl keys create` demande `-allow` ou `-admin`, et une clé maîtresse ou `-plaintext`.
- Export et import S3 sont refusés sans `-s3-buckets`.
- pprof demande `-admin-pprof`.
- Go 1.26.12 au moins pour compiler.
- Les réponses suivent le vrai DynamoDB, plus DynamoDB Local : ordre des contrôles, types et textes d'erreur. Un client qui lit ces textes peut voir la différence.
- `CreateTable` et `UpdateTable` refusent ce que dynafdb ne fait pas, au lieu de l'ignorer : `ResourcePolicy`, une clé KMS cliente, les index vectoriels.
- Pendant une mise à jour progressive, un `NextToken` PartiQL de l'ancienne version ne sert pas dans la nouvelle. Une transaction PartiQL rejouée avec son `ClientRequestToken` et `ReturnConsumedCapacity` peut être refusée (`IdempotentParameterMismatch`).
- La sauvegarde du cluster entier (`fdb.backup` dans le chart) est à activer : sans elle, rien ne survit à la perte de FoundationDB.

Limites connues :

- Après un 503, l'écriture a pu passer. Le SDK la renvoie, et une mise à jour comme `ADD` peut s'appliquer deux fois : utiliser une condition, ou `TransactWriteItems` avec `ClientRequestToken`.
- Pas d'IAM ni de STS. Les droits se règlent par clé, action et table.
- Un item dont les clés (table et GSI) contiennent des milliers d'octets nuls est refusé s'il dépasse la taille de clé de FoundationDB (10 000 octets) : DynamoDB l'accepte.
- Expérimental : `-cells`, `-peer-regions`, `-mrsc-cell`.
