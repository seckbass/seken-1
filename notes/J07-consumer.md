# J07 — Consumers Kafka

## 1. Répartition des partitions

Le topic `orders` du cluster local contient **3 partitions** (`P0`, `P1`, `P2`). Avec l’affectation `RangeAssignor` (affectation contiguë, utilisée ici) et des consumers appartenant au même groupe, la répartition attendue est :

| Consumers dans le groupe | C1 | C2 | C3 | C4 | Consumers inactifs |
|---:|---|---|---|---|---:|
| 1 | P0, P1, P2 | — | — | — | 0 |
| 2 | P0, P1 | P2 | — | — | 0 |
| 3 | P0 | P1 | P2 | — | 0 |
| 4 | P0 | P1 | P2 | — | 1 |

Un consumer au-delà du nombre de partitions reste membre du groupe mais ne reçoit aucune partition ; un seul consumer du groupe lit une partition donnée à un instant donné. L’affectation exacte peut différer avec un autre assignor.

## 2. Temps de rebalance : arrêt propre et arrêt brutal

Le dépôt ne contient pas de chronométrages comparatifs vérifiables : les durées ci-dessous sont donc **à mesurer**, et non des résultats inventés. Le consumer du projet appelle `consumer.close()` dans son bloc `finally` ; un `kill` brutal ne permet pas cet arrêt coopératif. Dans les deux cas, relever le temps entre l’arrêt du processus et le message `ASSIGNED` (ou la reprise du traitement) sur le consumer restant.

| Scénario | Observation à noter | Comportement attendu |
|---|---|---|
| Arrêt propre (`Ctrl+C`, hook puis `close()`) | À relever au chronomètre : ____ s | Le membre quitte le groupe et déclenche le rebalance sans attendre l’expiration du délai de session. |
| Arrêt brutal (`kill -9` / arrêt forcé du processus) | À relever au chronomètre : ____ s | Kafka détecte l’absence du membre après expiration de son délai de session ; la reprise est généralement plus lente. |

Pour obtenir une mesure comparable, noter l’heure de l’arrêt et l’heure de la première nouvelle affectation, répéter chaque scénario plusieurs fois et consigner la configuration effective du groupe. L’arrêt brutal ne doit être utilisé que pour ce test contrôlé.

## 3. Garanties et offsets observés

`OrderConsumer` désactive l’auto-commit, traite les records puis appelle `commitSync()` après le lot : c’est une stratégie **at-least-once**. Si le processus tombe après le traitement d’un record mais avant le commit, ce record peut être relu (doublon possible) ; avec cet ordre traitement-puis-commit, un record n’est normalement pas sauté par un commit anticipé. L’application métier doit tolérer les retraitements (idempotence). Aucun test d’arrêt avec comptage effectif des doublons/pertes n’est enregistré dans le dépôt.

Relevé du cluster local pendant cette édition (`order-service`, sans membre actif) :

| Partition | Offset committé (prochaine position de lecture) | Log-end offset | Lag | Doublon/perte constaté lors d’un test ? |
|---:|---:|---:|---:|---|
| P0 | 1680 | 1684 | 4 | Non mesuré |
| P1 | 850 | 852 | 2 | Non mesuré |
| P2 | 2066 | 2070 | 4 | Non mesuré |

Ces offsets décrivent l’état observé du groupe, pas le résultat d’un test de crash. Pour mesurer les doublons, journaliser les couples `(partition, offset)` traités avant et après un crash, puis comparer aux offsets committés ; renseigner ici les offsets et le nombre de records retraités ou manquants. Le `lag` seul ne prouve ni doublon ni perte.

## 4. Commandes `kafka-consumer-groups.sh`

Exemples exécutés dans le conteneur `kafka-1` du `docker-compose` local (Kafka écoute sur le réseau interne au port `19092`). Remplacer `order-service` ou `orders` pour viser un autre groupe ou topic.

```bash
# Lister les groupes
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092 --list

# Décrire les offsets, le lag et les membres/affectations
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092 --describe --group order-service
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092 --describe --group order-service --members --verbose

# Prévisualiser une remise à zéro à earliest (ne modifie rien)
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092 --group order-service \
  --topic orders --reset-offsets --to-earliest --dry-run

# Appliquer la remise à zéro après vérification de la prévisualisation
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092 --group order-service \
  --topic orders --reset-offsets --to-earliest --execute
```

Un reset nécessite que le groupe n’ait **aucun consumer actif**. Il déplace les offsets et peut faire retraiter des records ; vérifier le `--dry-run` avant `--execute`.

## 5. `session.timeout.ms` vs `max.poll.interval.ms`

`session.timeout.ms` détecte la perte des heartbeats d’un consumer, tandis que `max.poll.interval.ms` expulse un consumer qui n’appelle pas `poll()` assez souvent, même si ses heartbeats continuent.

Dans `OrderConsumer`, `max.poll.interval.ms=10 000`, `max.poll.records=5` et le traitement simule 3 secondes par record : un lot de cinq peut donc prendre 15 secondes, dépasser l’intervalle de poll et provoquer un rebalance avant le commit du lot.