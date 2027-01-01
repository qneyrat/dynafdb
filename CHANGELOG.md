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

Limites connues :

- Après un 503, l'écriture a pu passer. Le SDK la renvoie, et une mise à jour comme `ADD` peut s'appliquer deux fois : utiliser une condition, ou `TransactWriteItems` avec `ClientRequestToken`.
- Pas d'IAM ni de STS. Les droits se règlent par clé, action et table.
- Expérimental : `-cells`, `-peer-regions`, `-mrsc-cell`.
