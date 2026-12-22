# dynafdb

L'API DynamoDB sur FoundationDB, en Go. Les SDK AWS s'y connectent avec un simple endpoint override.

Nom provisoire. État au 2026-12-22 : plan de contrôle, items, Query/Scan, Batch, LSI/GSI synchrones, transactions, Streams et TTL, throttling, PartiQL, backups à la demande et PITR, export et import S3 tournent sur FoundationDB 7.4. Sur les suites d'ExtendDB et d'Alternator, les 5 895 tests qui passent sur DynamoDB Local passent aussi chez nous (serveur lancé avec `-auth signed`, voir `test/conformance/README.md`). Backups, PITR, export et import ne sont pas implémentés par DynamoDB Local : ils ne sont vérifiés que par nos tests et nos scénarios, pas contre le vrai service.

Démarrer : voir [docs/dev.md](docs/dev.md) (`scripts/dev-up`, puis `scripts/dev-serve`).

- [docs/00-decisions.md](docs/00-decisions.md) : décisions prises et questions ouvertes (fichier canonique)
- [docs/01-plan.md](docs/01-plan.md) : état de l'art, contraintes FDB, architecture, phases
- [docs/dev.md](docs/dev.md) : environnement de dev, architecture du code, points d'extension
