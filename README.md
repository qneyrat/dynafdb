# dynafdb

L'API DynamoDB sur FoundationDB, en Go. Les SDK AWS s'y connectent avec un simple endpoint override.

Nom provisoire. État au 2026-12-22, au terme du plan (P0 à P6) : plan de contrôle, items, Query/Scan, Batch, LSI/GSI synchrones, transactions, Streams et TTL, throttling, PartiQL, backups à la demande et PITR, export et import S3 tournent sur FoundationDB 7.4. P6 ajoute les cellules (plusieurs clusters FDB derrière un routeur, déplacement d'une table entre cellules sans arrêt) et les global tables : MREC entre régions (réplication asynchrone, dernier écrivain gagnant) et MRSC en approximation sur un cluster FDB multi-région.

Conformité : sur les suites d'ExtendDB et d'Alternator, les 5 895 tests qui passent sur DynamoDB Local passent aussi chez nous (serveur lancé avec `-auth signed`, voir `test/conformance/README.md`). Sur deux cellules, avec des tables déplacées entre elles pendant la passe, 5 892 / 5 895 : les 3 écarts sont des transactions sur des tables placées dans deux cellules, refusées exprès (décision D16). Ces passes datent d'avant les corrections de la revue critique du 22/12/2026 et n'ont pas été refaites ; les déplacements pendant la passe à deux cellules venaient d'une boucle lancée à la main, sans script dans le dépôt.

Ce qui n'est vérifié que par nos tests et nos scénarios, pas contre le vrai service : backups, PITR, export et import, cellules et global tables (DynamoDB Local ne les a pas, le vrai DynamoDB n'est pas accessible). Tout a tourné sur un seul Mac, dans un conteneur, sans vraie latence entre régions. Le détail par phase est dans [docs/01-plan.md](docs/01-plan.md) §8.

Pour une mise en production, il reste à :

- faire confirmer ou changer les décisions prises par défaut (liste en tête de [docs/00-decisions.md](docs/00-decisions.md)) ;
- lancer la suite de conformité contre le vrai DynamoDB et corriger les écarts (le vrai service est l'arbitre, D13) ;
- déployer sur un vrai cluster Kubernetes avec l'opérateur FDB (le chart n'est validé qu'hors ligne) et mesurer la courbe de passage à l'échelle (sortie de P4) ;
- monter une CI (rien ne tourne automatiquement aujourd'hui) ;
- décider d'une autorisation : `-auth sigv4` authentifie sans autoriser, toute clé valide a tous les droits sur toutes les tables ([docs/ops.md](docs/ops.md), « Authentification ») ;
- tester sur un vrai réseau entre régions : bascule MRSC, RPO d'une perte de région, délai de réplication MREC ;
- tester la sauvegarde du cluster FDB entier (`FoundationDBBackup`), seul filet contre la perte d'un cluster ;
- passer à FDB 8.0 sur un cluster de test (D3, Q5) ;
- combler les manques connus de P6 : conversion STRONG d'une table non vide, synchronisation des réglages entre régions, attributs `aws:rep:*` des tables 2017, global tables avec `-cells`, `BatchExecuteStatement` pendant le fence d'une migration.

Démarrer : voir [docs/dev.md](docs/dev.md) (`scripts/dev-up`, puis `scripts/dev-serve`).

- [docs/00-decisions.md](docs/00-decisions.md) : décisions prises et questions ouvertes (fichier canonique)
- [docs/01-plan.md](docs/01-plan.md) : état de l'art, contraintes FDB, architecture, phases
- [docs/dev.md](docs/dev.md) : environnement de dev, architecture du code, points d'extension
- [docs/ops.md](docs/ops.md) : déploiement, dimensionnement, runbooks (dont cellules, migration, multi-région)
- [docs/observability.md](docs/observability.md) : métriques, sondes, traces
- [docs/04-bench.md](docs/04-bench.md) : campagne de charge P4 et ses limites
- [docs/global-tables.md](docs/global-tables.md) : spécification et implémentation des global tables
- [docs/multi-region.md](docs/multi-region.md) : laboratoire FDB multi-région, mesures de bascule

## Licence

Apache-2.0, voir [LICENSE](LICENSE).
