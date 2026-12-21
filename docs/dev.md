# Développer sur dynafdb

## Environnement

- Go 1.25 sur l'hôte (macOS arm64). Les paquets purs (sans FoundationDB) se testent directement : `go test ./internal/number/...`.
- Les paquets qui parlent à FoundationDB utilisent cgo et `libfdb_c`. Ils tournent dans le conteneur de dev :
  - `docker compose -f deploy/dev/compose.yml up -d --build` (FDB 7.4.8, 3 processus, base `single ssd`) ;
  - `scripts/dgo test ./internal/engine/...` lance `go` dans le conteneur, dépôt monté sur `/src`.
- Oracle de référence : DynamoDB Local tourne sur l'hôte, `http://localhost:8001` (hors dépôt, dans `~/Dev/perso/dynafdb-tools/ddblocal`). Le vrai DynamoDB tranche en cas de doute, mais on n'a pas d'identifiants AWS pour l'instant.
- Python pour les tests boîte noire : `~/Dev/perso/dynafdb-tools/.venv/bin/python` (boto3, pytest, requests). Identifiants factices : `AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x`, région `us-east-1`.
  Attention : DynamoDB Local exige des noms de table de 3 caractères minimum.

## Règles

- Les paquets purs n'importent jamais `github.com/apple/foundationdb/...`.
- `internal/types.AV` et `internal/number` sont le contrat partagé. Ne pas changer leurs signatures exportées sans mettre à jour tous les appelants.
- Les messages d'erreur renvoyés aux clients reprennent ceux de DynamoDB mot pour mot. En cas de doute, interroger DynamoDB Local et copier son message.
- Tout comportement observable se vérifie contre l'oracle avant d'être considéré fini.
- `gofmt` et `go vet` propres. Pas de dépendance externe sans raison écrite dans le commit.
