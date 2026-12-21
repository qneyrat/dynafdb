# dynafdb

L'API DynamoDB sur FoundationDB, en Go. Les SDK AWS s'y connectent avec un simple endpoint override.

Nom provisoire. État au 2026-12-21 : plan de contrôle, items, Query/Scan, Batch, LSI/GSI synchrones, transactions, Streams et TTL tournent sur FoundationDB 7.4. Sur les suites d'ExtendDB et d'Alternator, 3 754 des 5 895 tests qui passent sur DynamoDB Local passent aussi chez nous ; PartiQL explique 1 837 des échecs restants.

Démarrer : voir [docs/dev.md](docs/dev.md) (`scripts/dev-up`, puis `scripts/dev-serve`).

- [docs/00-decisions.md](docs/00-decisions.md) : décisions prises et questions ouvertes (fichier canonique)
- [docs/01-plan.md](docs/01-plan.md) : état de l'art, contraintes FDB, architecture, phases
- [docs/dev.md](docs/dev.md) : environnement de dev, architecture du code, points d'extension
