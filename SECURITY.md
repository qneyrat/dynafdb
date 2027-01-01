# Sécurité

Pour signaler une faille, utiliser le signalement privé de GitHub (onglet « Security », « Report a vulnerability »), pas une issue publique. Donner la version (`dynafdb -version`), la configuration utile et de quoi reproduire.

Seule la dernière version mineure reçoit des correctifs de sécurité.

Ce que dynafdb protège, et ce qu'il laisse à l'exploitant (certificats, clé maîtresse, chiffrement des disques, réseau) : [docs/ops.md](docs/ops.md), « Authentification et secrets ».

Les cellules (`-cells`) et les régions (`-peer-regions`, `-mrsc-cell`) sont expérimentales.
