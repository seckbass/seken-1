# Kafka - Questions de révision

## Sommaire

1. [Pourquoi Kafka est-il rapide ?](#q1--pourquoi-kafka-est-il-rapide-)
2. [Différence entre `delete` et `compact`](#q2--différence-entre-delete-et-compact)
3. [Pourquoi au maximum 6 consumers actifs pour 6 partitions ?](#q3--pourquoi-au-maximum-6-consumers-actifs-pour-6-partitions-)
4. [Qu’est-ce que l’ISR ?](#q4--quest-ce-que-lisr-)
5. [Pourquoi KRaft a-t-il remplacé ZooKeeper ?](#q5--pourquoi-kraft-a-t-il-remplacé-zookeeper-)

## Q1 - Pourquoi Kafka est-il rapide ?

Kafka obtient un débit élevé en combinant un journal append-only, le cache de pages du système, des transferts efficaces vers le réseau, le batching et le parallélisme. Il minimise ainsi les opérations aléatoires, les copies et le coût fixe de chaque requête.

### 1. Écriture séquentielle dans un journal append-only

Les nouveaux enregistrements sont ajoutés à la fin du journal d’une partition. Kafka n’a pas à rechercher une case libre ni à modifier en place des enregistrements dispersés : il écrit séquentiellement dans le segment courant, puis ouvre un nouveau segment selon les limites configurées. Les accès séquentiels aux disques, y compris aux HDD, sont beaucoup plus rapides que des accès aléatoires avec déplacements répétés des têtes de lecture/écriture ; ils peuvent approcher le débit de la mémoire dans des scénarios adaptés.

### 2. Cache de pages du système d’exploitation

Kafka s’appuie fortement sur le **page cache** du système d’exploitation au lieu de maintenir un cache de données distinct dans le heap JVM. Les données récemment écrites ou fréquemment lues peuvent ainsi rester en mémoire et les lectures sont souvent servies sans accès physique au disque. L’OS effectue le flush vers le stockage de façon asynchrone.

La durabilité ne dépend donc pas d’un `fsync` synchrone à chaque message : elle repose notamment sur la réplication et sur la politique d’accusé de réception choisie. Cela ne signifie pas qu’un flush ou une synchronisation disque n’existent jamais, mais qu’ils ne sont généralement pas imposés pour chaque écriture individuelle.

### 3. Transfert « zero-copy »

Lors d’une lecture envoyée à un consumer, Kafka peut utiliser des mécanismes tels que `sendfile` (exposé dans Java notamment par `FileChannel.transferTo`) pour transférer les données depuis le fichier / page cache vers le socket sans les recopier à travers l’espace utilisateur de l’application. Le nombre de copies et de changements de contexte est réduit. **Cette voie zero-copy n’est pas applicable lorsque TLS impose le chiffrement applicatif des données** : dans ce cas, les données doivent être traitées pour être chiffrées.

### 4. Batching et compression

| Réglage / étape | Effet |
|---|---|
| Producteur : `batch.size` | Taille cible maximale du batch par partition (en octets) ; limite de regroupement, pas une taille garantie pour chaque lot. |
| Producteur : `linger.ms` | Temps maximal pendant lequel le producteur attend d’autres enregistrements pour compléter un batch, sous réserve des autres contraintes. |
| Compression producteur | `snappy`, `lz4` ou `zstd` peuvent compresser les données regroupées ; la compression par batch réduit les coûts de traitement et de transfert. |
| Consumer : `fetch.min.bytes` | Demande au broker d’attendre jusqu’à disposer d’un volume minimal à retourner, si possible ; le délai est plafonné par `fetch.max.wait.ms`. |

Les batches de records restent groupés sous forme de batches dans le journal et lors des transferts, plutôt que d’être traités uniquement comme des messages isolés. Le format binaire compact de Kafka limite également les coûts de sérialisation et de protocole.

### 5. Partitionnement et parallélisme

Les partitions permettent aux brokers de répartir les lectures et écritures et aux consumers d’un groupe de travailler en parallèle. Augmenter le nombre de partitions peut donc augmenter le parallélisme, dans la limite des ressources, de la configuration et de la charge. La clé détermine généralement la partition ; le choix de partitionnement a donc aussi des conséquences sur l’ordre et l’affinité des données.

**En résumé :**

```text
Producteur
  └─ regroupe + compresse les records
       └─ append séquentiel au journal de partition
            ├─ page cache OS ── flush asynchrone vers le disque
            └─ réplication pour la tolérance aux pannes

Consumer : journal/page cache ── (sendfile / transferTo si possible) ── socket
Partitions multiples ── parallélisme côté brokers et consumers
```

## Q2 - Différence entre `delete` et `compact`

`cleanup.policy` indique comment Kafka récupère l’espace des anciens segments. La rétention s’applique aux **segments**, pas à la suppression immédiate d’un record isolé.

| Aspect | `cleanup.policy=delete` | `cleanup.policy=compact` |
|---|---|---|
| Principe | Supprime des segments entiers une fois leur rétention dépassée. | Réécrit des segments en éliminant les anciennes valeurs de clés qui ont été remplacées. |
| Règle principale | `retention.ms` (7 jours par défaut) ou `retention.bytes` par partition ; lorsque les limites sont dépassées, des segments admissibles sont supprimés. | Conserve au moins la dernière valeur connue par clé dans la partie nettoyée du journal ; le cleaner travaille en arrière-plan. |
| Segments | Le segment actif n’est pas supprimé ; la suppression ne concerne que des segments fermés/inactifs qui satisfont les conditions de rétention. `segment.bytes` et `segment.ms` déterminent quand un segment est roulé, sans supprimer eux-mêmes les données. | Le cleaner examine les segments éligibles, en distinguant des régions « dirty » (pas encore compactées) et « clean » (déjà compactées). Le segment actif ne peut pas être compacté comme un segment fermé. |
| Contrôles | `retention.ms`, `retention.bytes`, `segment.bytes`, `segment.ms`. | `min.cleanable.dirty.ratio` (seuil de proportion dirty ; valeur par défaut usuelle 0.5), `min.compaction.lag.ms` et `delete.retention.ms`. |
| Offsets / ordre | Après suppression, les offsets historiques ne sont pas renumérotés ; des trous peuvent apparaître. | Les offsets conservés restent leurs offsets d’origine : ils ne sont pas renumérotés. L’ordre relatif des enregistrements restants est préservé, même si des offsets intermédiaires manquent. |
| Clés | Pas nécessaire pour l’expiration. | La clé est nécessaire pour que la compaction puisse regrouper les mises à jour d’un état. Kafka n’interdit pas systématiquement les records à clé nulle dans un topic compacté, mais ils ne peuvent pas être dédupliqués par clé comme les autres records. |

### Comment fonctionne la compaction

Le log cleaner utilise la clé pour repérer les versions obsolètes. La compaction garantit la conservation d’au moins la dernière valeur par clé dans les segments compactés ; elle ne constitue pas une garantie de suppression instantanée, et des segments encore dirty peuvent contenir des versions plus anciennes jusqu’au passage du cleaner.

Une valeur `null` pour une clé est un **tombstone** : elle signale que la clé doit être supprimée de l’état matérialisé. Le tombstone est conservé pendant `delete.retention.ms` (par défaut usuel : 24 heures), afin que les consommateurs qui reconstruisent l’état aient le temps de le voir ; il peut ensuite être retiré par la compaction. Cette durée doit être compatible avec le temps de rattrapage attendu des consumers.

**Exemple avant / après :**

```text
Avant (offset, clé, valeur)          Après compaction
(0, compte-7, 10)                   (2, compte-7, 12)
(1, compte-9,  4)                   (3, compte-9, null)  ← tombstone, tant qu’il est conservé
(2, compte-7, 12)
(3, compte-9, null)
```

Les entrées restantes gardent leurs offsets originaux. Après expiration du délai de rétention du tombstone et une compaction ultérieure, le tombstone lui-même peut disparaître ; `compacted` ne signifie donc pas que les offsets sont réécrits ou que chaque record ancien est immédiatement effacé.

### Usages et configuration

- `delete` : événements dont l’historique complet n’a d’intérêt que pendant une durée ou dans une limite de taille.
- `compact` : sujets d’état où le dernier état par clé importe, par exemple `__consumer_offsets`, les changelogs Kafka Streams, des tables d’état ou de configuration.
- `compact,delete` : combine les deux règles ; Kafka compacte les valeurs par clé tout en supprimant également les segments qui dépassent la rétention temporelle ou de taille. L’historique et les tombstones restent soumis aux politiques correspondantes.

Pour modifier la policy d’un topic avec les outils Kafka 4 (adapter `--bootstrap-server` et le nom du topic à l’environnement) :

```bash
bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name mon-topic \
  --alter --add-config cleanup.policy=compact

# Exemple combiné :
bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name mon-topic \
  --alter --add-config cleanup.policy=compact,delete

# Vérifier la configuration effective :
bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name mon-topic --describe
```

## Q3 - Pourquoi au maximum 6 consumers actifs pour 6 partitions ?

Dans un **même groupe de consumers**, une partition est assignée à un seul consumer à la fois. Six partitions peuvent donc alimenter au maximum six consumers actifs simultanément dans ce groupe. Un consumer actif peut traiter plusieurs partitions, mais une partition n’est pas partagée concurremment entre deux membres du même groupe.

| Nombre de consumers dans le groupe | Consumers actifs | Situation typique avec 6 partitions |
|---:|---:|---|
| 1 | 1 | Le consumer traite les 6 partitions. |
| 3 | 3 | Environ 2 partitions par consumer, selon l’assignateur. |
| 6 | 6 | Une partition par consumer. |
| 8 | 6 | Deux consumers n’ont aucune partition assignée et restent idle ; ils peuvent devenir utiles après le départ d’un membre et une réassignation. |

Pour augmenter le parallélisme au-delà de six tâches de consommation, il faut généralement augmenter le nombre de partitions (en tenant compte de l’impact opérationnel et du parallélisme d’écriture). Choisir la clé reste important : les records d’une même clé sont normalement routés vers la même partition, ce qui préserve leur ordre au sein de cette partition. Les clés et le partitionnement limitent donc le parallélisme disponible pour un ensemble de données donné.

Des **groupes différents** consomment indépendamment le même topic : chacun obtient sa propre affectation des partitions et son propre suivi des offsets.

### Affectation et protocole de groupe

Les stratégies classiques comprennent :

- `range` : répartit les partitions contiguës par topic entre les membres ; peut produire un déséquilibre lorsque plusieurs topics sont concernés.
- `roundrobin` : distribue les partitions à tour de rôle entre les membres.
- `sticky` : cherche une répartition équilibrée tout en minimisant les changements d’affectation lors d’un rebalance.
- `cooperative-sticky` : rééquilibrage coopératif/incrémental et affectation sticky, afin de limiter les révocations inutiles.

Dans Kafka 4, le nouveau protocole de consumer group associé à KIP-848 est disponible et s’active côté consumer avec `group.protocol=consumer` (le protocole classique demeure distinct ; l’usage du nouveau protocole dépend de la configuration compatible du cluster et des clients). Le protocole ne change pas la contrainte fondamentale : une partition n’a toujours qu’un seul consumer propriétaire dans le groupe à un instant donné.

Pour examiner membres, affectations et détails des partitions :

```bash
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group mon-groupe --members --verbose
```

## Q4 - Qu’est-ce que l’ISR ?

**ISR** signifie *In-Sync Replicas* (« répliques synchronisées »). Pour une partition répliquée, l’ISR est l’ensemble des répliques considérées suffisamment à jour : il inclut le leader et les followers qui continuent à répliquer dans le délai prévu. Le réglage broker `replica.lag.time.max.ms` (30 secondes par défaut dans la configuration usuelle) est un **critère temporel** : un follower qui ne récupère pas de données du leader pendant cette durée peut être retiré de l’ISR. Ce n’est pas une limite fixe de retard exprimée en nombre d’octets.

Exemple pour une partition :

| Partition | Réplicas configurés (`Replicas`) | Leader | ISR |
|---|---|---|---|
| `commandes-2` | `1,2,3` | `1` | `1,2` |

Le broker 3 est une réplique assignée mais n’est actuellement pas dans l’ISR. Le leader est lui-même membre de l’ISR.

### Rôle dans la durabilité et l’élection

- Avec `acks=all` (alias `acks=-1`), le producteur attend l’accusé des répliques actuellement dans l’ISR, sous réserve que le nombre minimal de répliques soit respecté.
- `min.insync.replicas` fixe le minimum d’ISR requis pour accepter une écriture `acks=all`. Si le minimum ne peut pas être satisfait, l’écriture échoue, typiquement avec `NotEnoughReplicasException` ou `NotEnoughReplicasAfterAppendException` selon le moment de la détection.
- Lorsqu’un leader devient indisponible, le contrôleur élit normalement le nouveau leader parmi les répliques admissibles de l’ISR. Avec `unclean.leader.election.enable=false`, une réplique hors ISR n’est pas élue simplement pour rétablir la disponibilité, ce qui évite de sacrifier les données les plus récentes au prix d’une indisponibilité possible.
- Le **high watermark** (HW) est la frontière jusqu’à laquelle les records ont été répliqués sur toutes les répliques actuellement dans l’ISR ; les consumers ne lisent normalement que jusqu’à cette frontière, afin de ne pas exposer comme stables des données susceptibles d’être perdues après un changement de leader.

Configuration courante privilégiant la durabilité, si la capacité et la disponibilité du cluster le permettent : facteur de réplication `RF=3`, `min.insync.replicas=2` et producteurs avec `acks=all`. Deux répliques synchronisées sont alors nécessaires pour accepter une écriture `acks=all` ; si l’ISR tombe sous deux, les écritures sont refusées plutôt que d’accepter un niveau de réplication inférieur au minimum. Le nombre d’ISR fluctue avec l’état des réplicas ; RF et `min.insync.replicas` ne signifient pas que les trois brokers seront toujours synchronisés.

### ISR en mode KRaft et diagnostic

En KRaft, le contrôleur actif maintient l’état des partitions dans le quorum et le journal de métadonnées. Pour signaler une modification d’ISR, le leader de partition adresse une requête `AlterPartition` au contrôleur ; les changements acceptés sont reflétés dans le journal de métadonnées du cluster.

```bash
# État et ISR des partitions d’un topic
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic commandes

# Partitions dont les réplicas sont en retard / hors ISR
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --under-replicated-partitions

# Partitions dont l’ISR est sous min.insync.replicas
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --under-min-isr-partitions
```

## Q5 - Pourquoi KRaft a-t-il remplacé ZooKeeper ?

KRaft (*Kafka Raft*) remplace l’architecture où Kafka dépendait d’un ensemble ZooKeeper distinct pour ses métadonnées de cluster. Le but de KIP-500 était de simplifier l’architecture, d’améliorer le passage à l’échelle et de rendre la gestion du contrôleur plus rapide et plus cohérente.

### Limites de l’architecture ZooKeeper

- **Deux systèmes à exploiter** : administrer et superviser Kafka ainsi qu’un ensemble ZooKeeper séparé ajoutait complexité et sources de panne.
- **Scalabilité des partitions** : les métadonnées de partitions et leur distribution rendaient plus difficile l’augmentation vers de très grands clusters.
- **Failover du contrôleur** : après la perte d’un contrôleur, son successeur devait reconstruire/recharger les métadonnées nécessaires depuis ZooKeeper ; le basculement pouvait être lent.
- **Propagation et source de vérité** : coordination et propagation des changements reposaient sur des mécanismes et RPC entre systèmes ; la séparation de l’état Kafka et des métadonnées ZooKeeper compliquait la cohérence et le diagnostic.

### Modèle KRaft

Les métadonnées du cluster sont gérées par un **quorum de contrôleurs** utilisant Raft. Le journal de métadonnées est stocké dans le topic interne `__cluster_metadata` (segments du journal de métadonnées sur les nœuds concernés). Les brokers consomment les mises à jour de ce journal et maintiennent leur vue des métadonnées. Le quorum élit un contrôleur actif et réplique de façon ordonnée les changements de métadonnées.

| Sujet | Architecture ZooKeeper | KRaft |
|---|---|---|
| Coordination / métadonnées | ZooKeeper séparé conserve des métadonnées de cluster ; Kafka communique avec lui. | Quorum de contrôleurs Kafka fondé sur Raft et journal de métadonnées Kafka. |
| Systèmes à exploiter | Brokers Kafka et ensemble ZooKeeper. | Composants Kafka avec rôles broker/controller ; pas de service ZooKeeper requis. |
| Contrôleur et récupération | Reconstruction de l’état à partir de ZooKeeper lors d’un basculement. | Réplication du journal de métadonnées ; un contrôleur élu peut reprendre à partir de l’état du quorum. |
| Évolution | Limites pratiques associées à la gestion et propagation de métadonnées à grande échelle. | Architecture conçue pour une meilleure scalabilité des métadonnées et des partitions. |

### Calendrier d’adoption

| Version Kafka | Étape |
|---|---|
| 2.8 | KRaft en aperçu / mode de prévisualisation (pas encore recommandé comme mode de production général). |
| 3.3 | KRaft considéré prêt pour la production. |
| 3.5 | Le mode ZooKeeper est déprécié. |
| 4.0 | ZooKeeper est supprimé ; les clusters Kafka 4 fonctionnent en mode KRaft. |

### Configuration KRaft

Les propriétés importantes comprennent :

| Propriété | Fonction |
|---|---|
| `process.roles` | Rôles du processus : `broker`, `controller` ou `broker,controller` (mode combiné). |
| `node.id` | Identifiant unique du nœud Kafka, broker ou contrôleur. |
| `controller.quorum.voters` | Membres du quorum de contrôleurs, généralement sous la forme `id@hôte:port` pour chaque votant. |

Exemple minimal illustratif pour un nœud combiné en environnement de développement (les ports, identifiants, chemins et paramètres de quorum doivent correspondre à la topologie réelle) :

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
```

En production, les contrôleurs sont généralement déployés en nombre impair et sur des nœuds dédiés lorsque l’isolation et la capacité l’exigent ; les brokers doivent pouvoir joindre le quorum de contrôleurs configuré. Les paramètres de formatage du stockage KRaft et d’identifiant de cluster sont également requis à l’initialisation du stockage selon la configuration choisie.
