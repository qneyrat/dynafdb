# Global tables : spécification pour dynafdb (P6)

État au 22/12/2026, écrit avant toute implémentation. Ce document fixe ce que dynafdb doit répondre sur la surface « global tables » de l'API : les 8 opérations encore dans `internal/server/unimplemented.go`, les membres global tables d'`UpdateTable`, `CreateTable` et `DescribeTable`, et la sémantique de réplication MREC et MRSC. Les deux agents suivants (plan de contrôle et MRSC, réplicateur MREC) partent d'ici.

Ce qui existe déjà et sert d'appui :

- Les structures de l'API sont toutes générées (`internal/api/ops_dynamodb_gen.go`, `shapes_gen.go`, `enums_gen.go`, SDK Go v1.76.2, vérifiées champ par champ contre botocore 1.45.5 par `TestSDKFieldParity` et `TestRoundTripBotocore`). Aucun type ne manquait ; les énumérations `ReplicaStatus` (10 valeurs), `WitnessStatus`, `GlobalTableStatus`, `MultiRegionConsistency`, `DisassociationMode`, `GlobalTableSettingsReplicationMode` sont identiques au modèle botocore. `internal/api/globaltables.go` ajoute ce que le modèle ne donne pas sous forme de code : chaînes de version, noms `aws:rep:*`, bornes des listes, lecture des unions « une action par membre » (`ReplicationGroupUpdate.Actions()`, `.Region()`), ARN de global table.
- Les constructeurs d'erreurs existent (`protocol.NewGlobalTableNotFoundException`, `NewGlobalTableAlreadyExistsException`, `NewReplicaNotFoundException`, `NewReplicaAlreadyExistsException`, `NewTableNotFoundException`, `NewIndexNotFoundException`, `NewReplicatedWriteConflictException`, `NewLimitExceededException`). Leurs messages par défaut sont des bouche-trous, pas des sources.
- `test/globaltables/spec_probe.py` sonde DynamoDB Local (87 requêtes) et rejoue les mêmes requêtes contre un dynafdb (`--compare`). Goldens : `test/globaltables/testdata/local.json`.

## 1. Sources et niveau de confiance

Chaque point porte sa source entre crochets :

| Marque | Source |
|---|---|
| [M] | modèle botocore 1.45.5 (`service-2.json` : formes, bornes, erreurs modélisées par opération, documentation des membres) ; même modèle que `internal/api` |
| [D:page] | documentation AWS lue le 22/12/2026 : `global-tables-mrsc`, `global-tables-mrec`, `V2globaltables_HowItWorks`, `V2globaltables_versions`, `V2globaltables.tutorial`, `globaltables-disassociate`, `globaltables-security`, `globaltables.V1`, `globaltables_HowItWorks`, `globaltables_reqs_bestpractices`, `Programming.Errors`, `ServiceQuotas`, pages `API_UpdateTable` et `API_CreateGlobalTable`, page CloudFormation `AWS::DynamoDB::GlobalTable`. Les pages d'API des 6 autres opérations n'ont pas été lues : leurs entrées et erreurs viennent du modèle [M], qui porte le même texte de référence |
| [L:id] | mesuré sur DynamoDB Local le 22/12/2026, cas `id` de `test/globaltables/testdata/local.json` |
| [E:fichier] | mesuré sur le vrai service par la suite ExtendDB (`tmp/extenddb/tests/...`), non revérifié par nous |
| [C] | choix dynafdb, à confirmer |
| NV | non vérifié : aucun message exact n'est connu, le texte proposé est le nôtre |

Aucune source accessible ne donne le texte exact des erreurs propres aux global tables (Local ne les implémente pas, le vrai service n'est pas accessible, ExtendDB ne mesure que des erreurs de type JSON, moto rien). Toutes les erreurs de validation de ce document sont donc NV, sauf mention contraire. Un texte a été mesuré sur le service par ExtendDB : `SerializationException` « Unexpected value type in payload » pour `ReplicaUpdates: ["x"]` (commentaire et ligne `ut-replica-update-string` de `tests/test_table_enum_members.py`, mesuré le 25/11/2026) ; les autres lignes `ut-replica-*` n'y vérifient que le type d'erreur. Deux textes viennent de la documentation (pas d'une réponse mesurée) :

- `ReplicatedWriteConflictException` : « One or more items in this request are being modified by a request in another Region. » [D:Programming.Errors] ;
- création de réplica refusée pour quota : « Cannot create a replica of table 'example_table' in region 'example_region_A' because its exceeds your current account limit in region 'example_region_B'. » (« similar to », [D:ServiceQuotas]).

L'ordre des validations ne se mesure nulle part : il est [C], calqué sur `catalog.UpdateTable` (forme, puis table, puis état, puis règles de combinaison, puis préconditions).

## 2. Ce que fait DynamoDB Local, et dynafdb aujourd'hui

Mesures `spec_probe.py` (Local, puis dynafdb `-auth signed` sur une cellule neuve ; `--compare` : sur 87 cas, 68 identiques à Local, 19 écarts déjà connus, identiques à la réponse de dynafdb enregistrée comme `ours` dans le golden, 0 écart inattendu) :

- Les 8 opérations (`CreateGlobalTable`, `UpdateGlobalTable`, `DescribeGlobalTable`, `ListGlobalTables`, `DescribeGlobalTableSettings`, `UpdateGlobalTableSettings`, `DescribeTableReplicaAutoScaling`, `UpdateTableReplicaAutoScaling`) : `400 UnknownOperationException` « An unknown operation was requested. », quel que soit le corps (vide, valide, membre du mauvais type, absent) [L:op-*]. Un corps JSON mal formé : Local répond encore UnknownOperationException, dynafdb `SerializationException` (lu avant l'aiguillage) [L:op-DescribeGlobalTable-malformed]. Requête non signée : `MissingAuthenticationToken` chez Local, `MissingAuthenticationTokenException` avec un autre texte chez dynafdb `-auth signed` [L:op-DescribeGlobalTable-unsigned]. Ces deux écarts existaient avant ; rien à voir avec les global tables.
- `UpdateTable` : Local ignore `ReplicaUpdates`, `MultiRegionConsistency` (même `"BOGUS"`), `GlobalTableWitnessUpdates`, `DisassociationProtectionEnabled`, `GlobalTableSettingsReplicationMode` (même `"BOGUS"`). Seuls : `400 ValidationException` « Nothing to update » [L:ut-replica-*, ut-mrc-*, ut-witness-*, ut-disassociation-protection, ut-settings-replication-mode*]. À côté d'un vrai changement (`DeletionProtectionEnabled`, `ProvisionedThroughput`), le changement s'applique et rien n'apparaît dans la description : ni `Replicas`, ni `GlobalTableVersion`, ni `MultiRegionConsistency` [L:ut-replica-with-deletion-protection, dt-gt-after-*]. Table absente : ResourceNotFoundException avant « Nothing to update » [L:ut-missing-table-replica]. dynafdb fait pareil (aucun code ne lit ces membres).
- Mauvais types JSON : Local répond 500 `InternalFailure` (liste remplacée par une chaîne) ou ignore le membre ; dynafdb répond `SerializationException`, le type que le vrai service a répondu à ExtendDB [E:test_table_enum_members.py, lignes ut-replica-*] [L:ut-ser-*] ; le texte diffère au moins pour `ReplicaUpdates: ["x"]` (service : « Unexpected value type in payload », dynafdb : « STRING_VALUE cannot be converted to Structure »). Écart existant de `protocol`, hors global tables. Pas de ligne ExtendDB pour `MultiRegionConsistency` numérique ni `GlobalTableWitnessUpdates` en chaîne : leur `SerializationException` est notre choix.
- `CreateTable` accepte et ignore `GlobalTableSourceArn` et `GlobalTableSettingsReplicationMode` (même `"BOGUS"`, même un nombre pour l'ARN) [L:ct-src-*] ; dynafdb ignore aussi, mais refuse le nombre (`SerializationException`).
- Les noms `aws:rep:updatetime`, `aws:rep:updateregion`, `aws:rep:deleting` sont des noms d'attributs ordinaires (Put, Get, projection par `#alias`, Update, Delete) ; écrits en clair dans une `ProjectionExpression`, erreur de syntaxe sur `:rep` [L:item-*-aws-rep].
- Aucun test de référence des suites de conformité (les 5 895 qui passent sur Local) n'envoie ces opérations ni ces membres : `grep` sur `tmp/conformance/local/*/*.tsv`. Les lignes ExtendDB qui en envoient (`ut-replica-*`, `ct-table-class-global-table-source-arn-number`, `test_global_table_arn_has_no_region`) échouent sur Local et ne sont pas dans la référence.

Les écarts Local / dynafdb existants sont listés dans `KNOWN` de `spec_probe.py` avec leur raison (TableId renvoyé, `message` en minuscule, TableClass appliqué par UpdateTable, SerializationException, DeleteTable `DELETING`).

## 3. Mode par défaut : aucune région paire

Contrainte : le mode actuel (une cellule, options par défaut) reste strictement identique ; la conformité de référence reste 5 895 / 5 895. Règle [C] (décision D15) :

- Sans région paire configurée, dynafdb répond exactement ce que répondent aujourd'hui Local et dynafdb (section 2), cas par cas : les 8 opérations restent `UnknownOperationException` ; `UpdateTable` ignore les 5 membres global tables (« Nothing to update » s'ils sont seuls) ; `CreateTable` ignore `GlobalTableSourceArn` et `GlobalTableSettingsReplicationMode` ; `DescribeTable` n'a aucun membre global tables ; les noms `aws:rep:*` restent libres. Les contrôles de forme du modèle sur ces membres (bornes, énumérations, `RegionName` requis) ne s'appliquent pas non plus : Local accepte `MultiRegionConsistency: "BOGUS"`.
- Garde-fou : `spec_probe.py --compare http://<ip>:<port>` sur un serveur sans région paire doit finir sur « 0 unexpected differences » : chaque cas est comparé à la réponse de Local, ou, pour les 19 écarts connus (`KNOWN`), à la réponse de dynafdb enregistrée (`ours`, `--record-ours`). Un changement de réponse sur l'un des 87 cas est donc vu.
- Ce qui active la surface : une configuration de régions (nom de la région locale et au moins une région paire). Concrètement (à fixer par l'agent du plan de contrôle) : un fichier ou des options dans `cmd/dynafdb/flags_regions.go`, par exemple `-region us-east-1 -peer-regions us-west-2=<endpoint ou fichier cluster>,...`. Dès qu'une région paire existe, les 8 opérations ont un handler (et quittent `plannedOwner`, ce que vérifie `TestUnimplementedList`) et les règles des sections 4 à 10 s'appliquent.
- Pour MREC, une région configurée est une cellule dynafdb (pour MRSC, la correspondance restait à décider, section 9 ; décidée depuis par D18, section 14 : une cellule multi-région partagée) : son propre répertoire `["dynafdb", cell]`, sur le même cluster FDB ou sur un autre (P6 « cellules »). Un `RegionName` valide est le nom d'une région configurée, locale ou paire. Le modèle ne donne ni motif ni longueur pour `RegionName` [M] ; un nom inconnu est refusé (section 6.1, NV).

## 4. Modèle : versions, ARN, comptes

- Deux versions [D:V2globaltables_versions] :
  - 2017.11.29 (Legacy) : tables créées vides dans chaque région, puis `CreateGlobalTable` ; gestion par les 6 opérations `*GlobalTable*` ; attributs `aws:rep:*` écrits dans chaque item ; deux enregistrements de stream par écriture ; TTL ni synchronisé ni répliqué ; réglages (GSI, autoscaling, chiffrement) non synchronisés ; métrique `PendingReplicationCount`.
  - 2019.11.21 (Current) : `UpdateTable` avec `ReplicaUpdates` sur une table existante, même pleine ; `DescribeTable` montre `GlobalTableVersion: "2019.11.21"` et `Replicas` ; un seul enregistrement de stream par écriture ; aucun attribut `aws:rep:*` ; TTL synchronisé et suppressions TTL répliquées ; GSI, autoscaling et chiffrement synchronisés.
- Reconnaître la version : `DescribeTable` contient `GlobalTableVersion: "2019.11.21"` pour une 2019 ; `DescribeGlobalTable` réussit pour une 2017 et répond `GlobalTableNotFoundException` sinon [D:V2globaltables_versions]. [C] : une table 2017 n'a pas de `GlobalTableVersion` dans `DescribeTable` (la doc ne le montre que pour 2019 ; NV) ; une table ne peut pas être des deux versions (`CreateGlobalTable` sur une table 2019 refusé, `ReplicaUpdates` sur une table 2017 refusé, NV).
- La mise à niveau 2017 → 2019 ne passe que par la console (aucune opération d'API) [D:V2globaltables_versions] : [C] pas de mise à niveau dans dynafdb.
- Deux modes de cohérence, choisis à la création, non modifiables ensuite : MREC (`EVENTUAL`, défaut) et MRSC (`STRONG`) [D:V2globaltables_HowItWorks]. Pas de MRSC en 2017.
- ARN :
  - réplica : `arn:aws:dynamodb:<région>:<compte>:table/<nom>` (même nom partout [D]) ; `ReplicaArn` dans `ReplicaDescription` [M] ;
  - global table 2017 : `arn:aws:dynamodb::<compte>:global-table/<nom>`, sans région [D:V2globaltables_versions], `api.GlobalTableARN`. Sur `DescribeTable`, le vrai service refuse ce format par « 1 validation error detected: Invalid AWS region in '<arn>' » [E:tests/python/test_table_arn_resource_type.py] ; Local et dynafdb (`catalog.ResolveTableName`) répondent aujourd'hui « Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', ... » (mesuré le 22/12/2026, hors goldens) : écart existant, hors global tables, à laisser tel quel en mode par défaut.
- Comptes : un seul compte par cellule (`-account`). Les global tables multi-comptes (`GlobalTableSourceArn`, `GlobalTableSettingsReplicationMode: ENABLED`) sont hors périmètre [C] : avec des régions configurées, `CreateTable` avec `GlobalTableSourceArn` → `ValidationException` NV « Multi-account global tables are not supported » (texte dynafdb) ; `GlobalTableSettingsReplicationMode` est accepté et répondu `ENABLED_WITH_OVERRIDES` sur une table globale d'un seul compte [M : « This mode is set by default for a same account global table »].

## 5. États et transitions

### 5.1 Table locale (`TableStatus`)

- `UpdateTable` est asynchrone : `ACTIVE` → `UPDATING` → `ACTIVE` [M]. Pendant une conversion MRSC, `TableStatus` peut alterner `UPDATING` et `ACTIVE` ; `ACTIVE` ne prouve pas la fin [D:global-tables-mrsc]. [C] dynafdb : la table locale est `UPDATING` du commit de l'`UpdateTable` jusqu'à ce que chaque réplica créé ou supprimé ait fini. Aujourd'hui dynafdb applique tout `UpdateTable` dans sa transaction et n'a pas d'état `UPDATING` (seul `CREATING` d'une table restaurée refuse, `MsgTableBeingCreated`) : c'est un état nouveau. Ce que le vrai service répond pendant `UPDATING` n'est mesuré que pour la capacité : un second changement de capacité → `ResourceInUseException` « Attempt to change a resource which is still in use: Table IOPS are currently being updated. Table: <name> », alors qu'un changement de `DeletionProtectionEnabled` passe [E:tests/python/test_update_table_status.py]. Pour un changement de réplica pendant `UPDATING` : `ResourceInUseException` « Attempt to change a resource which is still in use: ... », suite NV.
- Une seule opération de cycle de vie de réplica à la fois par global table (création, disassociation) [D:globaltables-disassociate].
- `DeleteTable` d'une table qui vient de servir de source : refusé pendant 24 h après la création du réplica [D:V2globaltables_HowItWorks, globaltables_HowItWorks] (message NV). [C] non appliqué par dynafdb (le délai vient du remplissage AWS ; chez nous un réplica `ACTIVE` n'a plus besoin de la source) : écart documenté.

### 5.2 Réplica (`ReplicaStatus`)

| De | Vers | Déclencheur | Source |
|---|---|---|---|
| — | `CREATING` | `ReplicaUpdates.Create` accepté (ou `CreateGlobalTable` en 2017) | [M] |
| `CREATING` | `ACTIVE` | copie initiale finie, réplication branchée | [M] |
| `CREATING` | `CREATION_FAILED` | échec de la copie ; AWS retire les réplicas partiels et le témoin, la table d'origine redevient régionale | [M enum], [D:global-tables-mrsc] |
| `ACTIVE` | `UPDATING` → `ACTIVE` | `ReplicaUpdates.Update`, changement de réglage synchronisé | [M] |
| `ACTIVE` / `CREATING` | `DELETING` → (retiré de `Replicas`) | `ReplicaUpdates.Delete` ; arrêter une conversion MRSC en cours = supprimer tous les nouveaux réplicas et le témoin dans la même requête | [M], [D:global-tables-mrsc] |
| `ACTIVE` | `REGION_DISABLED` | région désactivée ; au-delà de 20 h, retiré du groupe (MREC : converti en table régionale) | [M], [D:global-tables-mrec] |
| `ACTIVE` | `INACCESSIBLE_ENCRYPTION_CREDENTIALS` | clé KMS inaccessible ; MREC : 20 h puis table régionale ; MRSC : écritures et lectures fortes en erreur, 7 jours puis `ARCHIVING`/`ARCHIVED` ou inaccessible | [M], [D:globaltables-security] |
| `ACTIVE` | `REPLICATION_NOT_AUTHORIZED` | rôle de réplication refusé ; MREC : 20 h puis table régionale ; MRSC : `AccessDeniedException` sur écritures et lectures fortes, 7 jours puis inaccessible | [D:globaltables-security] |

[C] dynafdb produit `CREATING`, `ACTIVE`, `UPDATING`, `DELETING`, `CREATION_FAILED`. Pas de KMS ni d'IAM (D12, `-auth`) : jamais `INACCESSIBLE_ENCRYPTION_CREDENTIALS`, `REPLICATION_NOT_AUTHORIZED`, `ARCHIVING`, `ARCHIVED`. `REGION_DISABLED` seulement si un opérateur désactive une région (`dynafdbctl`, à définir) ; une région injoignable reste `ACTIVE` (MREC : « changes that have not reached it are replicated after it recovers » [D:global-tables-mrec]).

- `ReplicaStatusPercentProgress` est une chaîne [M] : [C] `"0"` à `"100"` pendant `CREATING` (part des plages copiées), absent ailleurs. Format NV.
- `ReplicaStatusDescription` : texte libre [M], [C] absent sauf `CREATION_FAILED` (cause).
- `ReplicaInaccessibleDateTime` : instant de la première inaccessibilité [M] ; [C] seulement avec `REGION_DISABLED`.

### 5.3 Témoin (`WitnessStatus`) et global table 2017 (`GlobalTableStatus`)

- `WitnessStatus` : `CREATING`, `ACTIVE`, `DELETING` [M]. Le témoin n'est pas une table du compte, ne se lit ni ne s'écrit, n'apparaît que dans `GlobalTableWitnesses` [D:global-tables-mrsc]. Attention : le tutoriel AWS interroge `GlobalTableWitnesses[*].ReplicaStatus`, le champ s'appelle `WitnessStatus` [M].
- `GlobalTableStatus` (2017) : `CREATING`, `ACTIVE`, `UPDATING`, `DELETING` [M]. [C] `CREATING` jusqu'à ce que tous les réplicas du groupe soient branchés ; `UPDATING` pendant un `UpdateGlobalTable` ; `DELETING` n'est jamais produit (aucune opération ne supprime une global table 2017 ; la dernière table supprimée la fait disparaître).

## 6. Opérations, version 2019.11.21

### 6.1 UpdateTable : `ReplicaUpdates`, `MultiRegionConsistency`, `GlobalTableWitnessUpdates`

Entrées [M] :

- `ReplicaUpdates` : liste de `ReplicationGroupUpdate`, au moins 1 ; chaque membre porte exactement une action [M] :
  - `Create` : `RegionName` (requis), `KMSMasterKeyId`, `ProvisionedThroughputOverride.ReadCapacityUnits` (≥ 1), `OnDemandThroughputOverride.MaxReadRequestUnits`, `GlobalSecondaryIndexes` (≥ 1 : `IndexName` requis, overrides de lecture), `TableClassOverride` ;
  - `Update` : mêmes membres, sur un réplica existant ;
  - `Delete` : `RegionName` (requis) ; supprime le réplica et ses items dans sa région [M] ;
  - `Disassociate` : `RegionName` et `DisassociationMode` (requis, seule valeur `WAIT_FOR_REPLICATION`) ; la seule mise à jour de la requête [M].
- `MultiRegionConsistency` : `EVENTUAL` | `STRONG`, valide seulement avec au moins un `Create` ; défaut `EVENTUAL` [M].
- `GlobalTableWitnessUpdates` : exactement 1 membre, `Create` ou `Delete` avec `RegionName` [M] ; témoin créé avec la global table MRSC, supprimé seulement avec un réplica [M].
- `DisassociationProtectionEnabled` : ne se combine avec aucun autre changement [M].

Validations, dans l'ordre [C] (NV pour chaque message ; « 1 validation error detected: ... » suit le format des contraintes existant, `catalog.enumErr`, `internal/partiql/exec/constraints.go` pour plusieurs contraintes en un message) :

1. Types JSON : `SerializationException` (déjà fait par `protocol.Unmarshal`, mesuré [E]).
2. Contraintes du modèle, toutes dans un message, ordre des membres du modèle :
   - `ReplicaUpdates` vide : « Value '[]' at 'replicaUpdates' failed to satisfy constraint: Member must have length greater than or equal to 1 » ;
   - `GlobalTableWitnessUpdates` vide ou de plus d'un membre : « ... at 'globalTableWitnessUpdates' failed to satisfy constraint: Member must have length less than or equal to 1 » (ou `greater than or equal to 1`) ;
   - énumérations : `multiRegionConsistency` « Member must satisfy enum value set: [EVENTUAL, STRONG] », `replicaUpdates.<n>.member.disassociate.disassociationMode` « [WAIT_FOR_REPLICATION] », `replicaUpdates.<n>.member.create.tableClassOverride`, `globalTableSettingsReplicationMode` « [ENABLED, DISABLED, ENABLED_WITH_OVERRIDES] » ;
   - requis : « Value null at 'replicaUpdates.<n>.member.create.regionName' failed to satisfy constraint: Member must not be null » (idem `update`, `delete`, `disassociate`, `globalTableWitnessUpdates.1.member.create.regionName`) ;
   - `provisionedThroughputOverride.readCapacityUnits` < 1 : « Member must have value greater than or equal to 1 ».
3. Table : absente ou `DELETING` → `ResourceNotFoundException` (`catalog.MsgTableNotFound`) [L:ut-missing-table-replica pour l'ordre table avant « Nothing to update »].
4. État : `CREATING` → `ResourceInUseException` `MsgTableBeingCreated` (existant) ; `UPDATING` → `ResourceInUseException`, texte NV (section 5.1) ; une autre opération de cycle de vie de réplica en cours sur la global table → `ResourceInUseException` NV [D:globaltables-disassociate].
5. Forme des actions :
   - membre sans action ou à plusieurs actions (`ReplicationGroupUpdate.Actions()`) → `ValidationException` NV « One or more parameter values were invalid: Each replica update must contain exactly one action » [M : « Each ReplicationGroupUpdate contains exactly one action »] ;
   - `Disassociate` avec une autre mise à jour (de réplica ou de table) → `ValidationException` [M, D:API_UpdateTable], message NV ;
   - `DisassociationProtectionEnabled` avec un autre changement → `ValidationException` [M], message NV ;
   - deux actions sur la même région → `ValidationException` NV ;
   - [C] `ReplicaUpdates` avec un autre changement de table (capacité, stream, GSI, TTL n'est pas dans UpdateTable, `TableClass`, `DeletionProtectionEnabled`) → `ValidationException` NV « One or more parameter values were invalid: ReplicaUpdates cannot be combined with other table updates ». La doc dit « You can only perform one of the following operations at once » [D:API_UpdateTable] sans lister les réplicas ; à vérifier sur le vrai service. `MultiRegionConsistency` et `GlobalTableWitnessUpdates` vont avec `ReplicaUpdates`.
6. Régions :
   - `RegionName` non configuré → `ValidationException` NV « One or more parameter values were invalid: Region <r> is not a known region » ;
   - `Create` de la région locale, ou d'une région qui a déjà un réplica → `ValidationException` NV (le modèle n'attache pas `ReplicaAlreadyExistsException` à UpdateTable [M]) ;
   - `Update`/`Delete` d'une région sans réplica → `ValidationException` NV (même raison : pas de `ReplicaNotFoundException` dans les erreurs d'UpdateTable [M]) ;
   - `Disassociate` d'une autre région que la région locale → `ValidationException` [M : « Set this value to the Region where you send the UpdateTable request »], message NV ;
   - dans la région de destination, une table de même nom existe déjà → `ValidationException` NV (AWS : le réplica est une nouvelle table [D:V2globaltables_versions]).
7. Cohérence :
   - `MultiRegionConsistency` sans `Create` → `ValidationException` NV [M] ;
   - `MultiRegionConsistency` différent du mode d'une table déjà globale → `ValidationException` NV [D:V2globaltables_HowItWorks : pas de changement en place] ;
   - `GlobalTableWitnessUpdates` sans `STRONG` → `ValidationException` NV [M] ;
   - MRSC, création : exactement 2 nouveaux participants (2 `Create`, ou 1 `Create` et 1 témoin), la table n'est pas déjà globale [D:global-tables-mrsc] ; sinon `ValidationException` NV ;
   - MRSC existant : `Create` refusé (« You cannot add replicas to an existing MRSC global table »), suppression d'un seul réplica ou du seul témoin refusée ; seules suppressions admises : les deux autres réplicas, ou l'autre réplica et le témoin, ensemble [D:global-tables-mrsc] ;
   - MREC → MRSC direct refusé [D:global-tables-mrsc].
8. Préconditions sur la table :
   - MRSC : TTL désactivé, aucun LSI, table `ACTIVE` [D:global-tables-mrsc] → `ValidationException` NV ; une transaction en vol au début de la conversion fait annuler la conversion [D] ([C] : impossible à voir chez nous, les transactions dynafdb sont des transactions FDB ; on refuse ensuite les transactions, section 9) ;
   - MRSC sur une table pleine : admis [D:global-tables-mrsc, section « Converting »] alors que le script du tutoriel dit « Table must be empty when enabling MRSC » [D:V2globaltables.tutorial] ; [C] admis ;
   - MREC, streams : « Streams are enabled by default on each MREC replica and cannot be disabled » [D:global-tables-mrec], mais le tutoriel active `NEW_AND_OLD_IMAGES` avant d'ajouter un réplica [D:V2globaltables.tutorial]. [C] : sans stream, le premier `Create` active un stream `NEW_AND_OLD_IMAGES` dans la même transaction ; avec un stream d'un autre `StreamViewType` → `ValidationException` NV ; ensuite, `StreamSpecification.StreamEnabled=false` sur un réplica MREC → `ValidationException` NV ;
   - capacité : modes identiques sur tous les réplicas [D:V2globaltables_HowItWorks] ; en provisionné, AWS exige l'autoscaling d'écriture [D:globaltables-security] ; [C] non exigé (on n'applique pas l'autoscaling, section 10).

Effets [C] :

- Dans la transaction de l'`UpdateTable` (marqueur D11 comme les autres changements de plan de contrôle) : descripteur mis à jour (`Table.SetExt("globaltable", ...)` : version, mode, réplicas et leurs overrides, témoin), statut `UPDATING`, job de création ou de suppression par réplica.
- `Create` : la table est créée dans la région de destination (même nom, clés, GSI, LSI pour MREC, capacité, SSE, classe, TTL pour MREC), puis remplie par copie par plages et rattrapage (P6, cellules : « copie par plages, rattrapage via le stream ») ; `ReplicaStatusPercentProgress` suit la copie.
- `Delete` : la table de la région de destination est supprimée avec ses items [M].
- `Disassociate` : frontière d'arrêt, attente que les autres réplicas aient reçu toutes les écritures faites localement jusqu'à elle, puis la table devient régionale (garde données, index, stream, TTL, backups) ; à deux réplicas, les deux deviennent régionales ; impossible à défaire [D:globaltables-disassociate]. Protection activée par défaut, à désactiver d'abord (`DisassociationProtectionEnabled=false`) [D]. MRSC et 2017 : refusé [D] → `ValidationException` NV.

Réponse : `TableDescription` de la table locale, `TableStatus: "UPDATING"`, `GlobalTableVersion: "2019.11.21"`, `Replicas` avec les nouveaux réplicas en `CREATING` (section 6.2 pour la liste).

### 6.2 DescribeTable d'une table globale

Membres ajoutés à `TableDescription` [M], présents seulement quand la table a au moins un réplica (ou un témoin) [C] ; une table régionale n'en a aucun [L:dt-*] :

| Membre | Valeur |
|---|---|
| `GlobalTableVersion` | `"2019.11.21"` [D:V2globaltables_versions] |
| `Replicas` | un `ReplicaDescription` par réplica : `RegionName`, `ReplicaStatus`, `ReplicaArn`, `ReplicaStatusDescription`, `ReplicaStatusPercentProgress`, `KMSMasterKeyId`, `ProvisionedThroughputOverride`, `OnDemandThroughputOverride`, `WarmThroughput`, `GlobalSecondaryIndexes` (overrides par GSI), `ReplicaInaccessibleDateTime`, `ReplicaTableClassSummary`, `GlobalTableSettingsReplicationMode` [M]. Après une disassociation : absent ou vide [M] |
| `MultiRegionConsistency` | `EVENTUAL` ou `STRONG` [M] ; [C] aussi présent pour MREC (`EVENTUAL`), NV |
| `GlobalTableWitnesses` | MRSC avec témoin : `[{RegionName, WitnessStatus}]` [M] |
| `DisassociationProtectionEnabled` | MREC 2019 : `true` par défaut [M] |
| `GlobalTableSettingsReplicationMode` | [C] `ENABLED_WITH_OVERRIDES` [M : défaut d'une global table d'un seul compte] |
| `StreamSpecification`, `LatestStreamArn` | MREC : stream `NEW_AND_OLD_IMAGES` (section 6.1) |

Contradiction sur le contenu de `Replicas` : l'exemple de la doc décrit la table en `us-east-2` et ne liste que `us-west-2` (« abridged ») [D:V2globaltables_versions] ; la page de disassociation dit que la liste, après disassociation, peut « contain only the local table » [D:globaltables-disassociate]. [C] : `Replicas` liste tous les réplicas, la région locale comprise, NV. À trancher dès qu'on a accès au vrai service.

### 6.3 CreateTable et DeleteTable

- `CreateTable` : rien de global tables sauf le multi-comptes (section 4). [C] `CreateTable` d'un nom qui est un réplica dans une autre région ne crée pas de réplica (c'est une table régionale distincte) ; un `Create` vers cette région sera ensuite refusé (section 6.1, point 6).
- `DeleteTable` d'un réplica MREC (2019) dans sa région : [C] supprime ce réplica et le retire du groupe partout (comportement documenté pour 2017 : « You can delete a global table's replica table the same as a regular table » [D:globaltables_HowItWorks] ; NV pour 2019). `DeletionProtectionEnabled` n'est pas synchronisé et reste vérifié localement [D:V2globaltables_HowItWorks].
- `DeleteTable` d'un réplica MRSC : refusé, `ValidationException` NV (on ne supprime pas un seul réplica [D:global-tables-mrsc]) ; le tutoriel supprime d'abord les autres réplicas et le témoin par `UpdateTable` [D:V2globaltables.tutorial].

### 6.4 DescribeTableReplicaAutoScaling

- Entrée : `TableName` (nom ou ARN, 1 à 1024) [M].
- Validations : contraintes [C] ; table absente → `ResourceNotFoundException` (`catalog.MsgTableNotFound`) [M].
- Réponse : `TableAutoScalingDescription` : `TableName`, `TableStatus`, `Replicas` (par réplica : `RegionName`, `ReplicaStatus`, `ReplicaProvisionedReadCapacityAutoScalingSettings`, `ReplicaProvisionedWriteCapacityAutoScalingSettings`, `GlobalSecondaryIndexes` avec `IndexName`, `IndexStatus` et réglages lecture/écriture) [M]. [C] les réglages enregistrés par `UpdateTableReplicaAutoScaling` / `UpdateGlobalTableSettings`, absents si jamais posés ; une table régionale a `Replicas` réduit à la région locale, NV.

### 6.5 UpdateTableReplicaAutoScaling

- Entrées : `TableName` (requis), `ProvisionedWriteCapacityAutoScalingUpdate`, `GlobalSecondaryIndexUpdates` (≥ 1), `ReplicaUpdates` (≥ 1, `RegionName` requis, réglages de lecture et par GSI) [M].
- Validations [C] : contraintes du modèle (bornes, `TargetValue` requis dans une politique, `PolicyName` 1 à 256 `\p{Print}`, `AutoScalingRoleArn` 1 à 1600) ; table absente → `ResourceNotFoundException` ; table `UPDATING` → `ResourceInUseException` [M] ; région ou index inconnu → `ValidationException` NV (le modèle n'attache ni `ReplicaNotFoundException` ni `IndexNotFoundException` à cette opération [M]) ; `MinimumUnits` > `MaximumUnits` → `ValidationException` NV ; table `PAY_PER_REQUEST` → `ValidationException` NV.
- Effet : réglages enregistrés et synchronisés (écriture : tous les réplicas ; lecture : par réplica) [D:V2globaltables_HowItWorks], pas appliqués (section 10).
- Réponse : `TableAutoScalingDescription` comme 6.4, `TableStatus` `UPDATING` [C].

## 7. Opérations, version 2017.11.29

Valables seulement avec des régions configurées (section 3). Un nom de global table est le nom commun des tables.

### 7.1 CreateGlobalTable

- Entrées : `GlobalTableName` (requis, 3 à 255, `[a-zA-Z0-9_.-]+`), `ReplicationGroup` (requis, liste de `{RegionName}`, sans borne dans le modèle) [M].
- Validations, dans l'ordre [C] :
  1. contraintes du modèle (`globalTableName`, `replicationGroup` null, `replicationGroup.<n>.member.regionName` null) ;
  2. région inconnue, en double, ou région locale absente du groupe → `ValidationException` NV ;
  3. global table de ce nom déjà existante, ou table déjà réplica 2019 → `GlobalTableAlreadyExistsException` [M] (2019 : NV) ;
  4. une région du groupe sans table de ce nom → `TableNotFoundException` [M : « A source table with the name TableName does not currently exist within the subscriber's account or the subscriber is operating in the wrong Amazon Web Services Region »], message NV ;
  5. préconditions [D:globaltables_reqs_bestpractices, M] → `ValidationException` NV, une par condition : même schéma de clés ; stream activé avec `NEW_AND_OLD_IMAGES` ; aucune table du groupe ne contient d'item ; GSI de mêmes noms et mêmes clés ; LSI de mêmes noms et mêmes clés ; mêmes réglages de capacité d'écriture (« same write capacity management settings »).
- Réponse : `GlobalTableDescription` : `GlobalTableName`, `GlobalTableArn` (`api.GlobalTableARN`), `CreationDateTime`, `GlobalTableStatus: "CREATING"`, `ReplicationGroup` (`ReplicaDescription` avec `RegionName` ; [C] `ReplicaStatus` en plus, NV : l'exemple de la doc ne montre que `RegionName`).
- Erreurs modélisées : `LimitExceededException`, `InternalServerError`, `GlobalTableAlreadyExistsException`, `TableNotFoundException` [M].

### 7.2 UpdateGlobalTable

- Entrées : `GlobalTableName`, `ReplicaUpdates` (requis, liste de `ReplicaUpdate` : `Create{RegionName}` ou `Delete{RegionName}`) [M]. Ajouter et retirer dans la même requête est permis, déconseillé [M].
- Validations [C] : contraintes ; membre sans action ou à deux actions (`ReplicaUpdate.Actions()`) → `ValidationException` NV ; global table inconnue → `GlobalTableNotFoundException` [M] ; `Create` d'une région déjà membre → `ReplicaAlreadyExistsException` [M] ; `Delete` d'une région non membre → `ReplicaNotFoundException` [M] ; table absente dans la région ajoutée → `TableNotFoundException` [M] ; préconditions de 7.1, dont « none of the new or existing replica tables in the global table can contain any data » [D:globaltables_reqs_bestpractices] et mêmes capacités d'écriture provisionnée et maximale [M] → `ValidationException` NV.
- Effet : `Delete` retire le réplica du groupe sans supprimer sa table, qui devient indépendante [D:globaltables_HowItWorks : « the table is completely disassociated from the global table »]. La même page dit plus bas « You cannot sever the replication and have copies of the table exist as independent entities » à propos de `DeleteTable` : [C] `UpdateGlobalTable Delete` garde la table, `DeleteTable` la supprime.
- Réponse : `GlobalTableDescription`, `GlobalTableStatus: "UPDATING"` [C].
- Erreurs modélisées : `InternalServerError`, `GlobalTableNotFoundException`, `ReplicaAlreadyExistsException`, `ReplicaNotFoundException`, `TableNotFoundException` [M].

### 7.3 DescribeGlobalTable

- Entrée : `GlobalTableName` (requis, contraintes de `TableName`) [M].
- Erreur : inconnue, ou table 2019 → `GlobalTableNotFoundException` [M, D:V2globaltables_versions], message NV.
- Réponse : `GlobalTableDescription` (7.1), statut courant.

### 7.4 ListGlobalTables

- Entrées : `ExclusiveStartGlobalTableName`, `Limit` (≥ 1, 100 par défaut), `RegionName` (filtre : global tables qui ont un réplica dans cette région) [M].
- Validations [C] : `Limit` < 1 « 1 validation error detected: Value '<n>' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1 » (format de `streams`), NV ; `RegionName` inconnu : [C] liste vide.
- Réponse : `GlobalTables` (`GlobalTableName`, `ReplicationGroup` de `{RegionName}`), toujours présent même vide [C] ; `LastEvaluatedGlobalTableName` quand la page est pleine [M] ; tri par nom en octets [C]. [C] seules les global tables 2017 sont listées (opération de l'API Legacy), NV.

### 7.5 DescribeGlobalTableSettings

- Entrée : `GlobalTableName` [M].
- Erreur : `GlobalTableNotFoundException` [M].
- Réponse : `GlobalTableName`, `ReplicaSettings` : par région `RegionName` (requis), `ReplicaStatus`, `ReplicaBillingModeSummary`, `ReplicaProvisionedReadCapacityUnits`, `ReplicaProvisionedWriteCapacityUnits`, réglages d'autoscaling lecture et écriture, `ReplicaGlobalSecondaryIndexSettings` (`IndexName`, `IndexStatus`, capacités et autoscaling), `ReplicaTableClassSummary` [M]. [C] capacités lues dans le descripteur de chaque région, 0 en `PAY_PER_REQUEST`.

### 7.6 UpdateGlobalTableSettings

- Entrées : `GlobalTableName` (requis), `GlobalTableBillingMode` (« If not specified, the global table defaults to PROVISIONED »), `GlobalTableProvisionedWriteCapacityUnits` (≥ 1), `GlobalTableProvisionedWriteCapacityAutoScalingSettingsUpdate`, `GlobalTableGlobalSecondaryIndexSettingsUpdate` (1 à 20, `IndexName` requis), `ReplicaSettingsUpdate` (1 à 50, `RegionName` requis, lecture, autoscaling lecture, GSI 1 à 20, `ReplicaTableClass`) [M].
- Validations [C] : contraintes ; `GlobalTableNotFoundException` ; région de `ReplicaSettingsUpdate` non membre → `ReplicaNotFoundException` ; index inconnu → `IndexNotFoundException` ; table d'un réplica `UPDATING` → `ResourceInUseException` ; quota de capacité → `LimitExceededException` [M pour les noms d'erreurs] ; messages NV. La phrase « If GlobalTableBillingMode is not specified, the global table defaults to PROVISIONED » [M] : [C] un appel sans `GlobalTableBillingMode` ne change pas le mode actuel (lire la phrase comme le défaut à la création), NV.
- Effet : capacité d'écriture et mode appliqués à tous les réplicas et à leurs GSI de même nom ; lecture et classe par réplica [D:globaltables_reqs_bestpractices] ; autoscaling enregistré.
- Réponse : comme `DescribeGlobalTableSettings`.

## 8. Sémantique MREC (2019, et 2017 où c'est dit)

Réplication et conflits :

1. Asynchrone, « typically within a second or less » ; une région injoignable reçoit les changements en retard à son retour, et ses propres écritures repartent aussi [D:global-tables-mrec, globaltables_HowItWorks].
2. Conflit = même item modifié dans deux régions : gagne la version de plus grand horodatage interne (last writer wins), sur l'item entier, pas par attribut ; toutes les régions convergent vers elle [D:global-tables-mrec].
3. Suppression : une suppression est une version comme une autre (pierre tombale datée) ; 2017 : « Delete any item with smaller timestamp » côté source, suppression en deux temps côté destination (`aws:rep:deleting` puis DeleteItem) [D:V2globaltables_versions]. [C] dynafdb : un `DeleteItem` (ou un `Delete` de transaction, un `DeleteRequest` de `BatchWriteItem`) d'un item absent dans sa région, jamais écrit ou déjà pierre tombale, n'est pas une version : ni estampille, ni pierre tombale, ni entrée de boîte d'envoi, ni enregistrement de flux, rien d'expédié. Les régions convergent, mais cette suppression ne participe pas au dernier écrivain gagnant : un `PutItem` de la même clé fait dans une autre région et pas encore reçu survit partout, même s'il est plus ancien (comme si la suppression était venue avant) ; une pierre tombale existante garde son estampille (`TestDeleteMissing`). Comportement d'AWS dans ce cas non vérifié.
4. Conditions (`ConditionExpression`, transactions) évaluées sur la version locale [D:global-tables-mrec]. Une écriture conditionnelle acceptée localement peut perdre ensuite contre une écriture plus récente d'ailleurs : pas d'erreur côté client.
5. Lecture fortement cohérente = dernière version présente dans la région locale [D:global-tables-mrec].
6. Transactions : atomiques dans la région de la requête, pas répliquées en bloc ; une autre région peut voir une partie d'une transaction validée [D:global-tables-mrec].
7. Écritures rapides sur un même item : peuvent être fusionnées en une seule écriture répliquée ; les streams des réplicas ne sont donc pas identiques ; l'ordre par item est gardé, pas l'ordre entre items [D:global-tables-mrec].

[C] dynafdb (plan §6, à concevoir par l'agent MREC) : horodatage hybride (HLC) par item, départage à égalité par nom de région, gardé dans l'item stocké hors des attributs visibles (jamais renvoyé, jamais compté dans la taille de l'item) ; pierre tombale par clé supprimée, gardée jusqu'à ce que chaque région paire ait acquitté une version plus récente ; réplicateur qui lit les enregistrements de stream de la cellule (D8) et applique dans la cellule distante une écriture conditionnelle « horodatage stocké < horodatage reçu » dans une transaction FDB. Écriture répliquée : pas de nouvelle réplication (marquée par son origine), mais un enregistrement dans le stream de la destination (« Each global table produces an independent stream based on all its writes, regardless of the origination point » [D:globaltables_HowItWorks]).

TTL :

- 2019 : réglage TTL synchronisé (`UpdateTimeToLive` dans une région s'applique à toutes) ; la suppression par TTL dans une région est répliquée aux autres ; elle ne consomme pas de capacité d'écriture dans la région d'origine, chaque suppression répliquée en consomme une dans sa destination [D:global-tables-mrec, V2globaltables_versions].
- 2017 : réglage non synchronisé, suppressions non répliquées [D:globaltables_HowItWorks, V2globaltables_versions]. La demande de départ regroupait les deux : elles diffèrent.
- [C] le balayage TTL tourne dans chaque région ; un item expiré peut être supprimé par deux régions, les deux pierres tombales convergent (même résultat).

Streams :

- 2019 : actifs par défaut sur chaque réplica, impossibles à désactiver [D:global-tables-mrec] ; un enregistrement par écriture, sans `aws:rep:*` [D:V2globaltables_versions].
- 2017 : deux enregistrements par écriture locale (attributs du client, puis `aws:rep:*`), un seul (attributs et `aws:rep:*`) pour une écriture répliquée [D:V2globaltables_versions].
- [C] 2017 dans dynafdb : les trois attributs sont écrits dans l'item (visibles par GetItem, Scan, streams, comptés dans la taille) ; `aws:rep:updatetime` est un nombre (epoch en secondes à la microseconde, NV), `aws:rep:updateregion` une chaîne, `aws:rep:deleting` un booléen. Un client qui les écrit lui-même : la doc dit seulement de ne pas le faire [D:globaltables_HowItWorks] ; [C] on accepte et on écrase. En 2019, ces noms restent des noms ordinaires [L:item-*-aws-rep].

Capacité et métriques :

- Une écriture répliquée consomme de la capacité d'écriture dans la région de destination ; un réplica provisionné peut throttler la réplication [D:V2globaltables_HowItWorks]. 2019 : 1 rWRU par écriture et par région ; 2017 : 2 pour un PutItem, etc. [D:V2globaltables_versions]. [C] le réplicateur passe par le throttling de la cellule de destination (dette permise, jamais de refus : la réplication attend).
- `ReplicationLatency` par couple source → destination, temps entre l'écriture dans une région et son apparition dans l'autre [D:global-tables-mrec] ; [C] histogramme Prometheus `dynafdb_replication_latency_seconds{source,destination}` et retard en enregistrements (équivalent de `PendingReplicationCount`, 2017 seulement chez AWS).

Réglages synchronisés [D:V2globaltables_HowItWorks] :

- toujours : mode de capacité, capacité d'écriture de la table et autoscaling d'écriture, définitions des attributs de clé, définitions des GSI, capacité d'écriture et autoscaling d'écriture des GSI, type SSE, warm throughput, maximum d'écriture à la demande ;
- synchronisés mais surchargeables par réplica : capacité de lecture et autoscaling de lecture (table et GSI), classe de table, maximum de lecture à la demande ; une mise à jour du réglage partagé dans une région peut remplacer la surcharge d'une autre ;
- jamais : protection contre la suppression, PITR, tags, Contributor Insights, Kinesis, politiques de ressource ;
- MREC : TTL et streams (ci-dessus).
- [C] un `UpdateTable` de réglage synchronisé (GSI créé ou supprimé, capacité) dans une région se propage aux autres par le plan de contrôle ; la table de chaque région est `UPDATING` jusqu'à la fin.

## 9. Sémantique MRSC

1. Exactement 3 régions participantes : 3 réplicas, ou 2 réplicas et 1 témoin [D:global-tables-mrsc, M].
2. Chaque écriture est répliquée de façon synchrone vers au moins une autre région participante avant la réponse ; journal de transactions répliqué ; les réplicas appliquent le journal, le témoin le garde sans table [D:global-tables-mrsc].
3. Lecture fortement cohérente (`ConsistentRead=true`) depuis n'importe quel réplica : dernière version, où qu'elle ait été écrite ; lecture par défaut : cohérence à terme, même en MRSC [D:global-tables-mrsc].
4. Écriture conditionnelle évaluée sur la dernière version [D:global-tables-mrsc].
5. `ReplicatedWriteConflictException` si une autre région modifie déjà le même item ; réessayable [D:global-tables-mrsc, Programming.Errors] ; erreur modélisée sur `PutItem`, `UpdateItem`, `DeleteItem`, `BatchWriteItem` seulement [M], `retryable` dans le modèle [M]. Message documenté : « One or more items in this request are being modified by a request in another Region. » (NV sur le fil). [C] BatchWriteItem : l'exception pour toute la requête si aucun item ne passe, sinon les items en conflit dans `UnprocessedItems` (comme le throttling, `capacity.Gate`), NV.
6. Non pris en charge : TTL, LSI, `TransactWriteItems` et `TransactGetItems` [D:global-tables-mrsc]. Réponses [C], NV : `UpdateTimeToLive` (activation) sur une table MRSC → `ValidationException` « One or more parameter values were invalid: Time to Live is not supported on multi-Region strongly consistent global tables » (texte dynafdb) ; transaction qui touche une table MRSC → `ValidationException` NV, avant toute lecture ; `ExecuteTransaction` (PartiQL) pareil ; LSI : déjà refusé à la conversion (section 6.1).
7. GSI : pris en charge, lectures d'index à cohérence à terme [D]. Chez dynafdb, les GSI sont synchrones (D6) : plus fort que demandé, sans écart visible.
8. Région isolée : un réplica qui joint au moins une autre région participante (réplica ou témoin) sert écritures et lectures fortes ; sinon seulement les lectures à cohérence à terme [D:global-tables-mrsc]. Au retour, rattrapage automatique ; jusque-là, écritures et lectures fortes « fail with a retryable server error » [D]. [C] `503 ServiceUnavailable` (comme le budget de retry épuisé), NV.
9. Streams : non activés par défaut ; activés, les mises à jour d'un même item arrivent dans le même ordre dans les streams de tous les réplicas [D:global-tables-mrsc]. Pas de `ReplicationLatency` [D].
10. Capacité : même mode sur tous les réplicas ; la réplication consomme de l'écriture [D]. Quota AWS : 400 global tables MRSC par compte [D:ServiceQuotas] ; [C] pas de quota.
11. Régions admises par AWS : 15 (`api.MRSCRegions()`), combinaisons entre continents comprises [D:global-tables-mrsc] ; la doc du modèle du témoin parle encore de « Region set » (US, EU, AP) [M]. [C] dynafdb accepte n'importe quelles régions configurées.

Correspondance avec FoundationDB (plan §6, à décider par l'agent MRSC ; décidée depuis par D18, section 14 : l'approximation du plan, deux régions de données dans une cellule FDB multi-région, le témoin étant le site du troisième coordinateur et des satellites, sans `ReplicatedWriteConflictException`) :

- L'approximation du plan (configuration multi-région de FDB, satellites synchrones, une région primaire en écriture, écritures relayées au primaire) s'écarte du contrat : FDB documente deux régions au plus ; la région distante est asynchrone ; une lecture forte depuis la région secondaire doit aller au primaire. Le contrat AWS demande 3 participants et des lectures fortes partout.
- Rapprochement possible : le témoin ressemble à un satellite FDB (journaux de transactions sans données). Un cluster FDB unique réparti sur trois sites (log routers et tlogs sur les trois, stockage sur les sites à réplica) donne écriture synchrone sur au moins deux sites et lectures fortes partout (chaque lecture prend une version de lecture au cluster), au prix de la latence inter-sites sur chaque commit et chaque version de lecture. Dans ce modèle, trois « régions » MRSC = trois cellules logiques ou une seule table vue depuis trois API ; `ReplicatedWriteConflictException` = conflit FDB entre deux commits venus de régions différentes, si on ne le réessaie pas en interne (choix à faire : réessayer comme aujourd'hui, ou exposer l'erreur quand l'autre écrivain est d'une autre région).
- Liste des écarts à tenir à jour par l'agent MRSC dans ce document.

## 10. Capacité et autoscaling par réplica : accepté, enregistré, appliqué ?

| Réglage | Accepté | Appliqué |
|---|---|---|
| `ProvisionedThroughputOverride.ReadCapacityUnits` (réplica, GSI) | oui | oui [C] : c'est la capacité de lecture du throttling local de la région du réplica |
| `OnDemandThroughputOverride.MaxReadRequestUnits` | oui | oui [C], même raison |
| `TableClassOverride`, `ReplicaTableClass` | oui | enregistré, renvoyé (`ReplicaTableClassSummary`), sans effet sur le stockage (comme `TableClass` aujourd'hui) |
| `KMSMasterKeyId` | oui | enregistré, renvoyé, aucun chiffrement (D12) |
| capacité d'écriture, mode | oui | synchronisés sur tous les réplicas, appliqués par le throttling de chaque région |
| autoscaling (`AutoScalingSettingsUpdate`, politiques de suivi de cible) | oui | enregistré et renvoyé (`DescribeTableReplicaAutoScaling`, `DescribeGlobalTableSettings`), jamais appliqué : pas d'Application Auto Scaling [C] |
| `WarmThroughput` | oui | renvoyé comme aujourd'hui |

## 11. Écarts et contradictions des sources

1. MRSC sur une table pleine : admis par la page MRSC (« whether it is empty or contains data »), refusé par un commentaire du script du tutoriel (« Table must be empty when enabling MRSC »). Choix de la spec : admis. Implémenté autrement (section 14) : une table non vide de la cellule de la région est refusée (`MsgStrongNotEmpty`), parce que la conversion recrée la table dans la cellule multi-région sans passer par la migration (D19) ; reste ouvert.
2. Régions MRSC : 3 parmi 15, continents mélangés (page MRSC) ; « within the same Region set » (doc du modèle, `CreateGlobalTableWitnessGroupMemberAction`). Choix : sans objet chez nous (régions configurées).
3. Streams MREC 2019 : « enabled by default ... cannot be disabled » (page MREC) contre activation préalable `NEW_AND_OLD_IMAGES` dans le tutoriel et l'exigence 2017. La page CloudFormation ajoute : « You must provide a value for this property if your global table contains more than one replica. You can only change the streams settings if your global table has only one replica. For Multi-Region Strong Consistency (MRSC), you do not need to provide a value » (un `StreamViewType` quelconque, semble-t-il). Choix : activés automatiquement (`NEW_AND_OLD_IMAGES`) s'il n'y en a pas, refus si un autre `StreamViewType` ; question ouverte : le vrai service accepte peut-être tout `StreamViewType`, et le réplicateur MREC ne devrait pas dépendre du type choisi par le client.
4. TTL : répliqué en 2019, pas en 2017.
5. Retrait d'un réplica 2017 : « completely disassociated » contre « You cannot sever the replication » sur la même page (le second parle de `DeleteTable`).
6. Tutoriel : `GlobalTableWitnesses[*].ReplicaStatus` au lieu de `WitnessStatus`.
7. `Replicas` liste-t-il la région locale ? Exemple abrégé (non) contre page de disassociation (peut-être). Choix : oui, NV.
8. `UpdateTable` : les erreurs modélisées ne comprennent ni `ReplicaAlreadyExistsException` ni `ReplicaNotFoundException` ; d'où `ValidationException` pour les régions déjà présentes ou absentes en 2019, alors que 2017 a ses exceptions dédiées.
9. Ce que Local fait, et que dynafdb garde en mode par défaut (section 3), n'est pas ce que fait le vrai service : Local ignore les membres global tables et valide `MultiRegionConsistency: "BOGUS"` sans erreur ; le vrai service les traite (au minimum l'énumération, NV).
10. `SerializationException` sur un membre de `ReplicaUpdates` qui n'est pas un objet : service « Unexpected value type in payload » [E], dynafdb « STRING_VALUE cannot be converted to Structure » (écart existant de `protocol`).

## 12. Tests à écrire

Les identifiants servent de référence dans les commits. « Go » = test Go dans le conteneur (`fdbtest.Open`, deux ou trois bases de test pour simuler les régions, ou des clusters FDB supplémentaires dans `dynafdb-dev`) ; « probe » = cas à ajouter à `spec_probe.py` ou à un scénario boto3 semblable contre un dynafdb à régions.

### 12.1 Mode par défaut (non-régression)

1. R1 — `spec_probe.py --compare` contre un serveur sans région paire : 0 écart inattendu (au 22/12/2026 : 87 cas, 68 identiques à Local, 19 identiques à `ours`).
2. R2 — `TestUnimplementedList` : tant qu'aucune région paire n'est configurée, les 8 opérations répondent `UnknownOperationException` ; le test doit couvrir les deux configurations une fois les handlers branchés.
3. R3 — conformité de référence 5 895 / 5 895 (`test/conformance/run.sh`, `-auth signed`).
4. R4 — `DescribeTable` sans région : aucun des membres de la section 6.2 (Go, sur le JSON).
5. R5 — `UpdateTable` : chacun des 5 membres seul → « Nothing to update » ; à côté d'un vrai changement → changement appliqué, membre ignoré ; `MultiRegionConsistency: "BOGUS"` accepté (Go, goldens `local.json`).

### 12.2 Plan de contrôle (2019)

6. CP1 — `ReplicaUpdates.Create` : réponse `UPDATING`, réplica `CREATING`, puis `ACTIVE` ; la table de destination a les mêmes clés, GSI, capacité, stream `NEW_AND_OLD_IMAGES`.
7. CP2 — `Create` sur une table pleine (10 000 items, un GSI) : tous les items et le GSI présents dans la destination, comparés item par item ; écritures concurrentes pendant la copie, aucune perdue (comme `TestBackupUnderConcurrentWrites`).
8. CP3 — `ReplicaStatusPercentProgress` croissant de `"0"` à `"100"` pendant la copie, absent après.
9. CP4 — chaque validation de 6.1 dans l'ordre : une requête par règle, puis des paires de fautes pour vérifier l'ordre (comme `gen_mgsi_oracle.py`).
10. CP5 — contraintes du modèle groupées en un message (`replicaUpdates` vide, `globalTableWitnessUpdates` à deux membres, énumérations, `regionName` null), comparées au format de `internal/partiql/exec/constraints.go`.
11. CP6 — `Delete` : la table de destination disparaît avec ses items, `Replicas` ne la liste plus, la table locale revient `ACTIVE` ; le stream de la destination reste lisible 24 h (règle existante).
12. CP7 — `Update` : overrides de lecture appliqués au throttling de la seule région visée ; `TableClassOverride` renvoyé dans `ReplicaTableClassSummary`.
13. CP8 — `Disassociate` : refusé avec la protection active ; protection désactivée seule (pas avec un autre changement) ; disassociation à trois réplicas (les deux autres restent globaux) et à deux (les deux deviennent régionales) ; écritures faites avant la frontière présentes partout ; refusée en MRSC.
14. CP9 — `UpdateTable` concurrent pendant `CREATING` → `ResourceInUseException` ; deux créations de réplica en parallèle sur la même global table → une refusée.
15. CP10 — idempotence D11 : `commit_unknown_result` injecté (`fdbx.Faults.UnknownNext`) sur l'`UpdateTable` de création ; la réponse rejouée est la première, un seul job de création.
16. CP11 — mort d'un worker pendant la copie : le job à bail reprend, la copie finit sans doublon ni trou.
17. CP12 — `DeleteTable` d'un réplica MREC : retiré du groupe partout ; d'un réplica MRSC : refusé.
18. CP13 — réglages synchronisés : GSI créé dans une région → créé dans les autres, `UPDATING` partout jusqu'à la fin ; `UpdateTimeToLive` dans une région → actif partout ; `DeletionProtectionEnabled` et tags restent locaux.
19. CP14 — `StreamSpecification.StreamEnabled=false` sur un réplica MREC → refusé ; table avec stream `KEYS_ONLY` → `Create` refusé.
20. CP15 — `DescribeTableReplicaAutoScaling` / `UpdateTableReplicaAutoScaling` : réglages enregistrés, renvoyés, synchronisés (écriture partout, lecture par réplica), capacité inchangée.

### 12.3 Plan de contrôle (2017)

21. CP16 — `CreateGlobalTable` : chaque précondition de 7.1 refusée séparément (stream absent, `NEW_IMAGE`, table pleine dans une région, clés différentes, GSI différent, LSI différent, capacité d'écriture différente, table absente → `TableNotFoundException`), puis création réussie, `GlobalTableStatus` `CREATING` → `ACTIVE`.
22. CP17 — `CreateGlobalTable` deux fois → `GlobalTableAlreadyExistsException` ; sur une table 2019 → refusé.
23. CP18 — `UpdateGlobalTable` : `ReplicaAlreadyExistsException`, `ReplicaNotFoundException`, `GlobalTableNotFoundException`, `TableNotFoundException` ; ajout refusé si une table du groupe contient un item ; `Delete` garde la table, qui ne reçoit plus rien.
24. CP19 — `DescribeGlobalTable` sur une table 2019 et sur un nom inconnu → `GlobalTableNotFoundException`.
25. CP20 — `ListGlobalTables` : pagination (`Limit` 1, 2, 100, `ExclusiveStartGlobalTableName`), filtre `RegionName`, `Limit` 0 refusé, tables 2019 absentes.
26. CP21 — `UpdateGlobalTableSettings` : capacité d'écriture appliquée à tous les réplicas et GSI ; lecture par réplica ; `ReplicaNotFoundException`, `IndexNotFoundException` ; `DescribeGlobalTableSettings` renvoie l'état.
27. CP22 — attributs `aws:rep:*` (2017) : présents dans chaque item écrit localement et répliqué, dans GetItem, Scan et streams ; deux enregistrements de stream par écriture locale ; absents en 2019.

### 12.4 MREC : convergence, conflits, partitions

28. E1 — convergence simple : écritures dans chaque région, lecture dans toutes après attente ; même Scan partout.
29. E2 — conflit concurrent sur un item (même clé écrite dans deux régions dans la même milliseconde, horloges décalées de ±500 ms) : toutes les régions convergent vers la même version, celle de plus grand HLC, départage par région à égalité ; l'item entier gagne (pas de fusion d'attributs).
30. E3 — conflit écriture / suppression : la pierre tombale plus récente gagne contre une écriture plus ancienne arrivée après elle ; l'inverse aussi ; pas de résurrection après la purge des pierres tombales.
31. E4 — condition évaluée localement : `attribute_not_exists` réussit dans deux régions pour la même clé, une seule version survit, aucune erreur client.
32. E5 — transactions : `TransactWriteItems` sur deux items dans une région ; dans l'autre, un lecteur peut voir un seul des deux items, puis les deux.
33. E6 — TTL 2019 : item expiré supprimé dans une région, suppression répliquée, une seule pierre tombale finale même si deux balayages le suppriment ; capacité consommée seulement dans la destination. TTL 2017 : non répliqué.
34. E7 — partition : la région isolée accepte écritures et lectures ; au retour, rattrapage dans les deux sens, convergence (E1 refait), `ReplicationLatency` remonte puis redescend.
35. E8 — réplicateur tué au milieu d'un lot : reprise sans perte ni double application visible (l'application conditionnelle sur l'horodatage rend le rejeu sans effet).
36. E9 — ordre par item : 1 000 mises à jour d'un même compteur dans une région ; la destination voit des valeurs croissantes (fusion permise, retour en arrière interdit).
37. E10 — boucle : une écriture répliquée n'est pas renvoyée à sa région d'origine ; trois régions en triangle, aucune amplification (compter les écritures appliquées).
38. E11 — GSI dans la destination à jour après chaque écriture répliquée (`dynafdbctl index check`).
39. E12 — throttling : destination provisionnée à 1 WCU, rafale dans la source ; la réplication prend du retard sans rien perdre, les clients de la destination sont throttlés.
40. E13 — différentiel : `test/differential` lancé contre la région A, réponses comparées à Local ; puis Scan de A et de B égaux après convergence.

### 12.5 MRSC

41. S1 — création : 3 réplicas, ou 2 + témoin ; refus de 1 seul nouveau participant, de 3 nouveaux, d'un `Create` sur une MRSC existante, de MREC → MRSC, d'une table avec TTL ou LSI.
42. S2 — lecture forte depuis chaque réplica juste après une écriture dans un autre : toujours la dernière version (1 000 tours, régions tirées au hasard).
43. S3 — écritures conditionnelles concurrentes depuis deux régions sur la même clé (`attribute_not_exists`) : exactement une réussit, l'autre reçoit `ConditionalCheckFailedException` ou `ReplicatedWriteConflictException`, jamais les deux réussites.
44. S4 — `ReplicatedWriteConflictException` : format (type, message documenté), réessayé par le SDK Go et boto3 ; `BatchWriteItem` : items en conflit dans `UnprocessedItems`.
45. S5 — refus : `TransactWriteItems`, `TransactGetItems`, `ExecuteTransaction`, `UpdateTimeToLive` (activation) sur une table MRSC, avant toute lecture ou écriture.
46. S6 — partition : un réplica coupé des deux autres sert les lectures à cohérence à terme, refuse écritures et lectures fortes (503) ; coupé d'un seul, il sert tout ; au retour, rattrapage puis service normal.
47. S7 — perte du témoin seul : les deux réplicas continuent (ils se joignent) ; perte d'un réplica et du témoin : le réplica restant refuse écritures et lectures fortes.
48. S8 — retour à une table régionale : suppression des deux autres participants ensemble acceptée, suppression d'un seul refusée ; arrêt d'une conversion en cours (suppression de tous les nouveaux pendant `CREATING`).
49. S9 — streams MRSC : désactivés par défaut ; activés sur deux réplicas, même ordre des enregistrements d'un même item.
50. S10 — durabilité (RPO 0) : écriture acquittée, région qui l'a reçue tuée tout de suite ; l'écriture est lisible (lecture forte) depuis un autre réplica.

## 13. Fichiers

- `internal/api/globaltables.go`, `internal/api/globaltables_test.go` : constantes et lecture des unions, tests de décodage (corps des tutoriels AWS, présence des listes, `TableDescription` d'un réplica, corps des goldens).
- `test/globaltables/spec_probe.py`, `test/globaltables/testdata/local.json` : sonde et goldens de DynamoDB Local.

## 14. Implémentation (agent gtctl, 22/12/2026)

Paquet `internal/globaltables` (fonctionnement détaillé dans son `doc.go`), branché par `internal/server/globaltables.go` et `cmd/dynafdb/flags_regions.go`. Décision D18. Ce qui est fait, et les choix [C] pris en écrivant le code (état à la fin de cet agent : le « backend MREC vide » dont parle cette section a été remplacé depuis par `internal/mrec`, section 15) :

- **Mode par défaut** : sans `-peer-regions`, les 8 opérations ont un handler qui répond `UnknownOperationException` avant de lire le corps (comme Local, même pour un corps du mauvais type) ; aucun hook dans le catalogue. Garde-fous : `spec_probe.py --compare` (87 cas, 0 écart inattendu, mesuré sur un serveur frais `-auth signed`), `TestDefaultMode`, `TestUnimplementedList` (10 opérations restent sans handler : Kinesis, Contributor Insights, resource policies).
- **Régions** : `-region` (la région du déploiement), `-peer-regions r=url,...`, `-region-secret-file`. API entre régions sous `/dynafdb-internal/v1/` sur le listener dynafdb (front), HMAC-SHA256 du secret partagé (v2 depuis la revue du 22/12/2026 : libellé `dynafdb-region-v2` sur l'opération, la région appelante, la région destinataire, la date, un nonce et l'empreinte du corps, en-têtes `X-Dynafdb-Region`, `-To`, `-Date`, `-Nonce`, `-Signature` ; la destinataire refuse une requête adressée à une autre région ou signée pour une autre opération, note le nonce dans sa cellule FoundationDB pendant environ 10 min et refuse un rejeu, quel que soit le processus de la région qui le reçoit, au prix d'un commit FDB de plus par requête ; les requêtes qui changent ou suppriment un réplica nomment l'ID de sa table ; remove-region ne retire que l'appelant, update-table ne change que les réglages d'UpdateGlobalTableSettings d'une table globale dont l'appelant est réplica ; les régions d'un groupe passent de v1 à v2 ensemble, un appel entre versions différentes est refusé et réessayé ; une région v2 qui n'envoie pas encore l'ID de table reçoit 400 sur delete-replica et update-table) ; SigV4 interne écarté (pas de signeur exporté par `internal/sigv4`, et il faudrait des clés par région). Un `RegionName` valide est une région configurée ; un `Create` vers une région sans déploiement (le témoin) est refusé comme région inconnue.
- **Ordre des validations de §6.1** suivi tel quel, messages dans `internal/globaltables/messages.go` (tous NV). Ajouts : `ReplicaUpdates.Create` d'une région qui a un réplica `CREATION_FAILED` est refusé comme réplica existant (à revoir) ; un `Update` de ce réplica aussi : ValidationException « One or more parameter values were invalid: The replica in Region <r> is CREATION_FAILED: delete it, then create it again » (message à nous ; seul `Delete`, puis un nouveau `Create`, en sort ; `TestReplicaUpdateCreationFailed`) ; `Update` de la région locale admis (surcharges du réplica local) ; `Delete` de la région locale refusé (`DeleteTable`).
- **États** : la table est `UPDATING` du commit jusqu'à ce que chaque changement de réplica soit fini ; un second changement pendant ce temps : `ResourceInUseException` « Attempt to change a resource which is still in use: Table is being updated: <nom> » (NV). Réplica : `CREATING` → `ACTIVE` (ou `CREATION_FAILED` après 10 min sans joindre la région, ou si la table y existe déjà ; un réplica `CREATION_FAILED` n'a pas de boîte d'envoi, §15 « Liens »), `UPDATING` → `ACTIVE`, `DELETING` → retiré. `ReplicaStatusPercentProgress` vient du réplicateur (`"0"` à `"99"`).
- **`DescribeTable`** : `Replicas` liste la région locale (§6.2, choix confirmé), `GlobalTableVersion` seulement en 2019, `DisassociationProtectionEnabled` seulement en MREC, `GlobalTableSettingsReplicationMode: ENABLED_WITH_OVERRIDES`. Avec le backend MREC vide, chaque réplica distant porte `ReplicaStatusDescription` « dynafdb: no MREC replicator is configured in this region; items are not replicated to or from this replica ».
- **MREC** : plan de contrôle complet (création, surcharges, suppression, disassociation, `DeleteTable` d'un réplica, flux `NEW_AND_OLD_IMAGES` activé dans la même transaction, flux non désactivable). Les items passent par l'interface `Replicator` (`internal/globaltables/replicator.go` : `Start`, `Progress`, `Drain`, `Stop`, `Lag`), appelée par le job de création ; le backend livré est **vide** (`NoReplication` : rien n'est copié ni répliqué, c'est dit dans `DescribeTable` et au démarrage). Pas encore : propagation par `UpdateTable` des réglages synchronisés (GSI, capacité, TTL ; CP13), réconciliation périodique de l'état du groupe (un push perdu n'est pas rejoué).
- **MRSC, correspondance avec FDB (§9, tranchée par D18)** : une cellule multi-région (`-mrsc-cell nom=fichier`, un cluster FDB multi-région du labo) servie par les pods de chaque région de `-mrsc-regions`, chacun avec `-fdb-datacenter-id` ; le témoin (`-mrsc-witness`) est une région sans déploiement, le site du coordinateur témoin et des satellites. La table STRONG vit dans cette cellule, ses métadonnées une fois dans son descripteur. Lecture forte depuis chaque région = version de lecture de la région active, le storage local attend la version (garantie mesurée par le labo, suivie sans cache de version) ; écritures depuis chaque région (relayées par le client FDB). Deux écritures concurrentes d'un même item sont un conflit FDB rejoué par la boucle de transaction : **jamais de `ReplicatedWriteConflictException`** (un seul séquenceur ; mesuré : deux `attribute_not_exists` concurrents depuis les deux régions, exactement un succès et un `ConditionalCheckFailedException`, 50 tours sur 50). Écarts assumés avec AWS : deux régions de données au plus (limite FDB), donc « 2 réplicas + témoin » est la seule forme servie par le labo (3 réplicas acceptés si la configuration en déclare 3) ; une lecture forte depuis la région non active paie un aller-retour WAN ; la perte de toute la région active demande `force_recovery_with_data_loss` (D17).
- **Conversion en STRONG** : depuis la cellule de la région, la table est recréée dans la cellule multi-région, donc **seulement vide** (« dynafdb converts only empty tables to multi-Region strong consistency (moving a table with items between cells is not available yet) », texte dynafdb) ; quelques millisecondes de `ResourceNotFoundException` pendant le passage. La table recréée garde ses tags, sa protection contre la suppression et sa date de création, mais a un autre `TableId` et un nouveau flux (l'ancien reste lisible 24 h, règle existante) ; PITR, backups et TTL ne suivent pas. Le contrôle « table vide » prend un conflit de lecture sur tout l'espace de la table : `TestStrongConversionUnderWrites` (écrivain pendant 12 conversions : 6 acceptées, 6 refusées, 568 écritures acquittées toutes relues) perd des écritures acquittées sans ce conflit. Une table de la cellule multi-région possédée par la région (après retrait des autres participants) se reconvertit en place, données comprises. §11.1 (MRSC sur table pleine) n'est donc tenu qu'à moitié, en attendant une migration entre cellules.
- **Refus MRSC** avant toute lecture : `TransactWriteItems`, `TransactGetItems`, `ExecuteTransaction` (« Transactions are not supported on multi-Region strongly consistent global tables », NV), `UpdateTimeToLive` à l'activation (texte de §9.6), `DeleteTable` d'un réplica, conversion d'une table avec TTL ou LSI ; une requête qui mêle tables STRONG et autres tables (`BatchWriteItem`...) est refusée (écart : AWS l'accepte).
- **Cellule multi-région et visibilité** : une table de cette cellule n'est vue que des régions qui en sont réplicas (STRONG) ou de sa région propriétaire (`State.Owner`) ; une table régionale d'une région n'est jamais vue d'une autre (test négatif dans `TestStrong` et `mrsc_scenario.py`). Les noms restent uniques dans la cellule : une région ne peut pas convertir une table dont le nom est pris là-bas par une autre région.
- **2017.11.29** : les 6 opérations, préconditions de §7.1 dans l'ordre de la doc, groupe `CREATING` → `ACTIVE` quand chaque région a reçu l'état ; `UpdateGlobalTable Delete` garde la table ; `UpdateGlobalTableSettings` applique capacité d'écriture et mode à tous les réplicas et la lecture par réplica (autoscaling accepté, ignoré) ; une région dont la vue du groupe ne contient pas encore la région qui applique la requête (envoi d'état manqué) refuse sa part avec `TableNotFoundException`, jusqu'au prochain envoi d'état. Pas d'attributs `aws:rep:*` (CP22 ouvert : affaire du réplicateur).
- **Autoscaling** : `UpdateTableReplicaAutoScaling` enregistre, `DescribeTableReplicaAutoScaling` renvoie, rien n'est appliqué (§10) ; réponse `TableStatus: UPDATING` (§6.5).
- **Tests** : `scripts/dgo test -race ./internal/globaltables/` (régions simulées dans un processus : une cellule par région et une cellule multi-région partagée, sous la racine de test) couvre R2, R4, R5, CP1, CP3 (sans progression intermédiaire : backend vide), CP4 (sous-ensemble), CP5, CP6, CP8, CP12, CP14, CP9 (second changement pendant `UPDATING`), CP10 (`commit_unknown_result` injecté : une seule tâche), CP15, CP16, CP17, CP19, CP20, S1, S2, S3, S5, S8, la conversion sous écritures et l'authentification de l'API interne. `test/globaltables/mrsc_scenario.py` : scénario boto3 sur deux déploiements (`scripts/dev-gt`) et le labo (`scripts/dev-mr`), bascule comprise (S6, S7 et S10 en partie : DC actif tué, pas de partition réseau). Non couverts : CP2, CP7 (overrides appliqués au throttling : seule la capacité de lecture provisionnée l'est), CP11, CP13, CP18 (partiel), CP21 (partiel), CP22, E1 à E13 (réplicateur), S4 (sans objet), S9.

## 15. Réplicateur MREC (agent mrec, 22/12/2026)

Paquet `internal/mrec` (fonctionnement détaillé dans son `doc.go`), branché comme backend `Replicator` de `globaltables` par `cmd/dynafdb/flags_mrec.go` (`-mrec`, vrai par défaut avec `-peer-regions`) et `internal/server/globaltables.go` (`BindCell` sur la cellule de la région). Décision D22. Choix [C] pris en écrivant le code :

- **Horodatage** : HLC par processus (ms << 16 | compteur), région d'origine, drapeaux suppression et service ; rangé hors de l'item, sous le préfixe de la table (`'v'` + composants de clé, `keys.TagVersion`) : jamais renvoyé, jamais compté dans la taille, ItemCount ni TableSizeBytes, invisible des lectures, backups, exports. Le codec d'item n'a pas changé (une seconde clé par item plutôt qu'un format v2 : une suppression a besoin d'un emplacement sans item, et aucun lecteur de l'espace `'i'` n'est touché). Ordre total (HLC, région) ; à HLC égal, le plus grand nom de région gagne. Item écrit avant que la table soit globale : estampille nulle, perd contre toute version répliquée.
- **Écriture locale** : estampille = max(horloge, estampille stockée + 1), lue dans la transaction (en parallèle de la lecture de l'item : `engine.Prefetcher`) ; une réécriture gagne toujours sur ce qu'elle remplace, quelle que soit l'horloge du processus.
- **Journal** : clé de l'item dans une boîte d'envoi par table (16 shards par hash de la clé de partition, clés versionstampées, `'r' 'j'`) ; l'expéditeur envoie la version **courante** de chaque clé écrite (§8.7 : fusion permise, ordre par item gardé). Pas le flux client (pas d'estampille, purgé à 24 h, contient les écritures répliquées, shards qui se divisent) ni le journal de backup (vidé par la maintenance sauf retenue).
- **Transport** : l'API interne de `globaltables` (`mrec-apply`, `mrec-link`, `mrec-dump`, même HMAC v2 : liés à la région destinataire et à leur opération, acceptés une fois ; `mrec-dump` ne sert qu'une table globale, MREC ou 2017 et pas en suppression, dont l'appelant est réplica, vérifié dans chaque transaction de lecture, NotMember sinon), pas de lecture directe du cluster FDB distant (il faudrait joindre chaque processus du cluster distant à travers le WAN et y tenir des transactions ; l'application dans la région de destination passe par ses hooks et son throttling). Une région connaît ses pairs par leur URL `-peer-regions`.
- **Application** : par paquets de 32 versions, transactions parallèles ; version plus ancienne ou identique à l'estampille stockée ignorée (rejeu sans effet, livraison au moins une fois) ; version plus récente écrite par `engine.Apply` (index, TTL, compteurs, **flux de la destination**). Une écriture répliquée n'entre dans aucune boîte d'envoi (jamais ré-expédiée) ; la version courante d'une clé écrite localement est envoyée quelle que soit son origine (la cible ignore sa propre version, périmée) : ne pas renvoyer les versions de la cible priverait un réplica recréé de ses anciens items (`TestReplicaRecreated`). Capacité débitée au throttling de la destination (dette, jamais de refus).
- **Liens** : un par (table, région paire) pour chaque réplica de l'état, `CREATING` compris (un lien doit exister avant que la boîte d'envoi soit taillée), retiré quand la région quitte l'état ; un lien vers un réplica `CREATION_FAILED` est retiré aussi, épinglé compris (sauf une épingle demandée après que la région a noté l'échec : nouvelle tentative, champ `FailedSince` du lien), pour que la boîte d'envoi soit taillée sans lui ; une table dont tous les autres réplicas ont échoué n'alimente plus sa boîte d'envoi (les écritures restent estampillées) et ce qui y restait est effacé ; un lien laissé par un ancien réplica de la même région est reconnu (`Since` du réplica) et repart en copie ; expédié par un seul processus du rôle worker sous bail (10 s, `-mrec-lease`) ; curseurs validés sous bail après la réponse du pair ; lien au repos réveillé par un watch FDB sur 16 compteurs de la boîte d'envoi.
- **Nouveau réplica** : `Start` épingle d'abord un lien vers le nouveau réplica dans chaque autre région qui écrit (curseurs de son lien le plus en retard), puis copie floue de la table par pages (avec les estampilles), puis rattrapage par la boîte d'envoi : la méthode de `internal/migrate` (copie puis journal), par l'API interne. La copie ne porte pas de pierres tombales, et aucune suppression n'est perdue pour autant : une suppression faite après la création du lien est dans sa boîte d'envoi (que la copie ait déjà lu l'item ou non, `TestBackfillDeletes`) et part comme version courante de la clé à la fin de la copie ; une plus ancienne a déjà été expédiée par tous les liens de sa région, et chaque région envoie la version courante de la clé, pas celle de l'entrée (`TestJoinAfterDelete`) ; l'application enregistre une pierre tombale même pour un item absent. Il faut pour cela que le nouveau réplica soit vide au début de la copie et que copie et rattrapage tiennent dans l'horizon des pierres tombales. `ReplicaStatusPercentProgress` = part de l'espace de hash copiée. `ACTIVE` quand le lien a trouvé la boîte vide.
- **Pierres tombales** : gardées `-mrec-tombstone-horizon` (24 h) après la suppression, puis ramassées. Risque documenté : une écriture plus ancienne restée non expédiée plus longtemps que l'horizon (région coupée un jour) ressuscite l'item (`TestTombstones` le montre). DynamoDB borne ce risque en sortant du groupe un réplica injoignable 20 h (REGION_DISABLED) ; dynafdb ne le fait pas encore.
- **TTL** : 2019, suppression par TTL répliquée (estampille marquée service, appliquée comme écriture du service dans la destination) ; deux balayages convergent. 2017 : non répliquée. Le réglage TTL n'est pas synchronisé (CP13 ouvert).
- **Supprimé/rejoint** : une table redevenue régionale perd estampilles, pierres tombales et boîte d'envoi (nettoyage par le superviseur, transaction qui revérifie le descripteur) ; un nouveau réplica repart d'une copie.
- **Limites connues** : réplica supprimé (ou disassocié `NOW`) avec des versions expédiées à certaines régions et pas à d'autres : ces régions restent différentes sur ces clés jusqu'à une nouvelle écriture (pas de relais entre régions, pas d'anti-entropie) ; pierre tombale ramassée avant qu'un lien en retard ait expédié la suppression : l'item reste dans la région en retard ; `Observe` sans borne (une horloge très en avance entraîne toutes les régions) ; `ReplicationLatency` mêle les deux horloges et son label `source` est la région qui expédie ; création bloquée tant qu'une région qui écrit ne répond pas à l'épinglage ; suppression d'un item absent non répliquée, qui perd contre un put concurrent même plus ancien (section 8, `TestDeleteMissing`) ; une création qui reprend une table du même groupe laissée dans sa région (tentative échouée, ou suppression de réplica abandonnée après `CreateTimeout`, la région étant injoignable chaque fois et à la validation du nouveau `Create`) part de ses items : un item supprimé depuis ailleurs y reste ; à l'échec d'une création, la région créatrice pousse l'état `CREATION_FAILED` aux autres régions (au mieux, pas à la région en échec) et une région qui ne tenait qu'une épingle vers ce réplica retire alors son lien ; si cet envoi se perd, elle garde le lien jusqu'au prochain envoi d'état ou jusqu'à ce que la cible réponde NotMember : d'ici là sa boîte d'envoi grossit si la cible est injoignable, et elle expédie vers la table `CREATING` laissée là-bas si la région créatrice n'a pu la supprimer ; `mrec-apply` et `mrec-link` vérifient l'ID du groupe, pas que l'appelant en est réplica.
- **Non faits** : attributs `aws:rep:*` et double enregistrement de flux en 2017 (CP22) ; synchronisation des réglages (CP13) ; sortie automatique d'un réplica injoignable (REGION_DISABLED) ; borne inférieure exacte de ce que chaque région a acquitté (ramassage exact des pierres tombales) ; ralentissement de la réplication par le throttling de la destination (dette seulement, E12 non testé) ; `index check` après réplication (E11 vérifié par Query sur GSI seulement) ; différentiel (E13).

Tests (`internal/mrec`, `scripts/dgo test -race ./internal/mrec/`, ou sur trois clusters d'un processus : `scripts/dev-mrec fdb-start`, puis `container exec -e MREC_TEST_CLUSTERS=$(scripts/dev-mrec env | cut -d= -f2) ...`) : E1 et E10 (`TestTwoRegions` : chaque écriture appliquée une fois par autre région), E2, E3, E4, E5, E7 (`TestConvergence` : trois régions, horloges à −400 ms, 0, +400 ms, écritures conflictuelles, suppressions et recréations, partition complète d'une région, lien arrêté ; puis état identique item par item avec les mêmes estampilles, et chaque item = l'écriture de plus grande estampille parmi toutes celles enregistrées par toutes les régions), E3 et horizon (`TestTombstones`), E6 (`TestTTLReplicated`), E8 (`TestLeaseTakeover`, deux processus par région), départage à HLC égal par horloges figées (`TestTieBreak`), CP8 avec items et attente de réplication (`TestDisassociate`), réplica supprimé puis recréé dans un groupe de trois (`TestReplicaRecreated`, échoue si l'on saute les versions de la cible), 2017 (`TestLegacy2017` : réplication, TTL non répliqué), E9 (`TestPerItemOrder`), CP2 et CP3 (`TestBackfill`, 2 000 items et un GSI, écritures pendant la copie), troisième région (`TestThirdRegionJoin`), CP6 avec items (`TestReplicaDeleteAndRejoin`), règle d'écriture locale (`TestLocalWriteAfterRemote`) ; ajoutés après la revue du 22/12/2026 : même clé écrite dans deux tables globales par une transaction (`TestReviewTransactTwoTablesSameKey`), suppression d'un item absent (`TestDeleteMissing`), suppressions pendant la copie (`TestBackfillDeletes`) et avant elle (`TestJoinAfterDelete`), réplica `CREATION_FAILED` sans boîte d'envoi (`TestCreationFailedOutbox`), épingle d'une troisième région retirée quand l'état avec l'échec lui parvient (`TestCreationFailedPinnedLink`), état poussé aux régions survivantes à l'échec (`TestCreationFailedPushed`), `Update` d'un réplica `CREATION_FAILED` refusé (`TestCreationFailedUpdateRefused`), `mrec-dump` réservé aux réplicas du groupe (`TestDumpCallerReplica`), `TestConvergence` avec deux processus par région et un écrivain par processus, chacun estampillant avec sa propre HLC (`TestConvergenceTwoPods` ; les applications entre régions n'arrivent qu'au premier processus), le vérificateur de bout en bout `test/mrec` contre trois régions d'un processus (`TestHarness`). Sensibilité vérifiée en cassant le code : sans comparaison d'estampilles, `TestConvergence` ne converge pas ; sans « stockée + 1 », `TestLocalWriteAfterRemote` diverge ; sans les épingles, `TestThirdRegionJoin` ne converge pas (3 essais sur 3). Bout en bout : `test/mrec` (binaires, `scripts/dev-mrec` ; il signe ses appels `mrec-dump` en `dynafdb-region-v2`, vecteur de référence commun avec `internal/globaltables`, et échoue quand il n'a rien à vérifier ou sur une réponse inattendue : [dev.md](dev.md), « Réplication MREC »).

Mesures du 22/12/2026, d'avant la revue critique du même jour : les passes de `test/mrec` ci-dessous ont tourné avec le vérificateur de l'époque (signature v1, que les serveurs actuels refusent ; toute réponse autre que 200 comptée comme « région arrêtée ») ; à refaire avec le vérificateur et les serveurs actuels avant de tenir ces chiffres pour acquis. Conditions (conteneur de dev partagé avec d'autres agents, 6 CPU ; trois clusters FDB d'un processus, moteur ssd, `--memory 1GiB --cache-memory 64MiB` ; trois `dynafdb` `-auth signed -throttle=off` ; bruit entre passes : jusqu'à 30 %) :

- Convergence (`test/mrec`, 3 régions, 4 écrivains par région, 200 clés, 20 s) : 49 240 écritures acquittées (≈ 2 460/s au total), 4 422 refusées par leur condition ; convergence 224 ms après la dernière écriture ; 52 830 écritures enregistrées, chaque clé (435) tient celle de plus grande estampille. Même chose avec `ap-northeast-1` tué pendant 10 s puis relancé (`-kill`, `-restart`, 30 s) : 49 328 acquittées, 360 refusées par la région morte, convergence 18 ms après la dernière écriture, 52 978 écritures vérifiées ; refait avec le binaire final, conteneur moins chargé : 88 858 acquittées (≈ 2 960/s), 348 refusées par la région morte, convergence 27 ms après, 95 279 écritures vérifiées sur 487 clés.
- Délai vu par un client (sonde : une clé neuve écrite dans `us-east-1`, première lecture éventuellement cohérente réussie dans les autres régions, interrogées toutes les 2 ms) : au repos p50 13,4 ms, p99 32-35 ms (clusters ssd, pendant une passe de conformité sur le cluster partagé ; 6,9 et 11,7 ms sur clusters memory sans autre charge) ; sous la charge conflictuelle ci-dessus p50 21-24 ms, p99 132-145 ms ; pendant la panne puis le retour d'une région p99 421 à 667 ms, max 1,4 à 2,7 s vers elle (rattrapage).
- `ReplicationLatency` (histogramme de la destination, bornes de seau ; items de 1 Ko, `dynafdb-bench` W, 16 clients dans `us-east-1`, deux destinations) : à 500 écritures/s p50 ≤ 10 ms, p99 ≤ 100 ms ; à 1 000/s p50 ≤ 25 ms, p99 ≤ 100 ms ; à saturation (16 clients sans cible : 961 à 1 579/s selon la passe) p50 ≤ 100 ms, p99 ≤ 250 ms sur la passe propre (la passe à 961/s rattrapait encore un arriéré : p50 ≤ 2,5 s).
- Débit de rattrapage (arriéré de ~115 000 versions de 1 Ko après une passe sans expéditeur) : 115 876 versions en 154 envois, 13,9 s d'envois cumulés, soit ≈ 8 300 versions/s par lien.
- Coût par écriture (PutItem de 1 Ko, 16 clients, 20 000 items, `us-east-1` lancé en `-roles api` pour ne mesurer que le chemin d'écriture) : table régionale avec flux `NEW_AND_OLD_IMAGES` 2 918 et 2 779 écritures/s, p50 3,8 et 4,0 ms ; table globale à trois régions 2 112 et 2 405/s, p50 5,0 et 4,5 ms (−14 à −28 %, +0,5 à +1,1 ms). Table régionale sans flux : 3 562 et 3 856/s, p50 3,0 ms. Avec l'expédition dans le même processus et les deux autres régions sur les mêmes CPU : 1 579/s (p50 6,9 ms), ce qui mesure surtout le conteneur partagé.
- Moteur memory de 128 Mo pour les clusters de test : à écarter, il se remplit (enregistrements d'audit, boîte d'envoi) et ratekeeper ralentit tout le cluster (lectures de 1,2 s observées) ; d'où ssd dans `scripts/dev-mrec`.
