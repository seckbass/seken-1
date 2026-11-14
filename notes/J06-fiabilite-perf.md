# Kafka — Fiabilité et performance du producer

## Comment configurer un producer pour ne perdre aucun message ?

Une garantie absolue de « zéro perte » n’existe pas indépendamment des hypothèses de panne et du code applicatif. Pour résister à la panne d’un broker, le producer doit demander une confirmation de toutes les répliques synchronisées, le topic doit avoir plusieurs répliques, et l’application doit traiter les échecs finaux au lieu de les ignorer.

### Configuration recommandée

```java
Properties props = new Properties();
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker1:9092,broker2:9092,broker3:9092");
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

props.put(ProducerConfig.ACKS_CONFIG, "all");
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
```

- **`acks=all`** : le leader attend la confirmation des répliques présentes dans l’ISR (l’ensemble des répliques synchronisées).
- **`enable.idempotence=true`** : le producer peut réessayer sans créer de doublons dans le journal Kafka pour une même session de producteur. Kafka l’active par défaut dans les versions récentes, mais l’indiquer explicitement rend l’intention claire. Cette option requiert notamment `acks=all` et au plus cinq requêtes en vol par connexion (`max.in.flight.requests.per.connection`).
- **`delivery.timeout.ms`** : borne le temps pendant lequel le producer tente de livrer un record. À l’expiration, l’échec est définitif pour cet envoi et doit être traité par l’application.

La durabilité dépend aussi de la configuration du topic et du cluster. Exemple courant pour un topic répliqué sur trois brokers :

```text
replication.factor=3
min.insync.replicas=2
```

Avec `acks=all`, Kafka refuse alors l’écriture si moins de deux répliques restent synchronisées, plutôt que d’accepter une écriture insuffisamment répliquée. Les répliques devraient être réparties entre des brokers et, si nécessaire, des zones de panne distinctes. Le choix de désactiver l’élection d’un leader non synchronisé (`unclean.leader.election.enable=false`) évite de promouvoir une réplique en retard au prix d’une disponibilité potentiellement moindre.

### Ne pas perdre les erreurs côté application

`send()` est asynchrone : son retour ne confirme pas que le broker a écrit le message. Il faut vérifier le résultat du callback ou de la `Future` et décider explicitement quoi faire d’un échec final (journalisation durable, reprise applicative ou file de quarantaine). Ne pas ignorer les exceptions.

```java
producer.send(record, (metadata, exception) -> {
    if (exception != null) {
        // Enregistrer l'échec et déclencher une stratégie de reprise adaptée.
        logger.error("Échec définitif de l'envoi", exception);
    }
});
```

À l’arrêt normal, appeler `close()` (ou `flush()` puis `close()`) pour attendre les envois déjà mis en tampon. Cela ne protège pas contre l’arrêt brutal du processus avant l’envoi : pour cette fenêtre, l’application doit conserver l’événement dans une source durable (par exemple une outbox transactionnelle) jusqu’à sa confirmation. L’idempotence du producer ne remplace pas l’idempotence métier, notamment si l’application rejoue des événements après un redémarrage.

## Comment maximiser le débit ?

Le débit augmente généralement lorsque le producer regroupe davantage de records par requête et que l’application ne bloque pas après chaque envoi. On peut conserver les garanties précédentes tout en réglant le batching et la compression :

```java
props.put(ProducerConfig.ACKS_CONFIG, "all");
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 64 * 1024);
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 64L * 1024 * 1024);
```

- **`linger.ms`** donne un court délai au producer pour réunir plus de records dans un batch. L’augmenter peut améliorer le débit, mais ajoute de la latence.
- **`batch.size`** augmente la taille cible des batches par partition. Des batches plus remplis amortissent le coût des requêtes ; une valeur trop élevée réserve davantage de mémoire sans bénéfice si le trafic est faible.
- **`compression.type`** (`lz4`, `zstd`, `snappy` ou `gzip`) réduit souvent le volume réseau et disque. Le meilleur choix dépend du coût CPU, du taux de compression et de la latence recherchée.
- **`buffer.memory`** permet d’absorber les pointes temporaires. Si les brokers ne suivent pas, le buffer finit par se remplir et `send()` peut bloquer jusqu’à `max.block.ms`, puis échouer.
- **Envoi asynchrone** : envoyer plusieurs records sans appeler `.get()` après chacun permet au Sender de regrouper les envois et de maintenir plusieurs requêtes en vol. Garder les callbacks courts pour ne pas bloquer le thread d’E/S.
- **Partitions et parallélisme** : vérifier que les partitions et les brokers peuvent traiter la charge. Une clé très fréquente peut concentrer les records sur une seule partition et limiter le débit ; ne pas supprimer ou modifier les clés sans vérifier les besoins d’ordre.

## Le compromis latence / débit / durabilité

Ces objectifs sont liés, mais les réglages ne produisent pas toujours un compromis simple et prévisible : attendre les répliques avec `acks=all` peut augmenter le coût d’une confirmation, tandis que des batches plus grands amortissent les requêtes et augmentent le débit. Le `linger.ms` peut ajouter une attente avant l’envoi lorsque le batch n’est pas encore plein. La compression réduit le trafic réseau, au prix de travail CPU. Les résultats dépendent aussi de la charge, du matériel, du nombre de partitions et de la configuration du cluster ; il faut donc mesurer sur l’environnement cible.

### Résultats de benchmark

Les mesures ci-dessous proviennent de `kafka-producer-perf-test.sh`, avec 500 000 records de 1 000 octets, `throughput=-1` et un broker bootstrap `kafka-1:19092`. Chaque ligne correspond à une exécution ; ce sont des mesures observées, pas des garanties de performance.

| `acks` | `linger.ms` | `batch.size` | Compression | Débit (records/s) | Latence moyenne | Latence max |
|---|---:|---:|---|---:|---:|---:|
| `all` | 0 | 16 KiB | aucune | 17 167 | 1 832,67 ms | 3 876 ms |
| `1` | 0 | 16 KiB | aucune | 38 533 | 782,46 ms | 1 183 ms |
| `all` | 20 | 16 KiB | aucune | 30 386 | 962,58 ms | 1 579 ms |
| `all` | 20 | 128 KiB | aucune | **82 740** | 306,86 ms | 499 ms |
| `all` | 20 | 128 KiB | LZ4 | 59 545 | 245,03 ms | 710 ms |
| `all` | 20 | 128 KiB | Zstandard | 51 031 | **11,73 ms** | 698 ms |

Dans ces essais, passer de `acks=all` à `acks=1` avec les autres paramètres identiques a plus que doublé le débit (17 167 à 38 533 records/s) et diminué la latence moyenne (1 832,67 à 782,46 ms), mais affaiblit la durabilité : le leader n’attend plus les répliques. En conservant `acks=all`, passer de `batch.size=16 KiB` à `128 KiB` avec `linger.ms=20` a donné le débit le plus élevé de ces essais (82 740 records/s). Avec ce batch de 128 KiB, LZ4 et Zstandard ont ici donné un débit plus faible que sans compression ; ces résultats peuvent varier selon le CPU, la charge et le réseau.

Les mesures Zstandard affichent une latence moyenne de 11,73 ms, mais des percentiles de 10 ms (p50), 20 ms (p95), 48 ms (p99) et 78 ms (p99,9), ainsi qu’un maximum de 698 ms. Il faut donc considérer la distribution et les valeurs de queue, et pas seulement la moyenne. Les runs sont des points de comparaison de cet environnement, non une comparaison contrôlée exhaustive ; répéter les tests dans un ordre alterné et sous une charge représentative avant de choisir.

`acks=0` ou `acks=1` peuvent donner un débit supérieur, mais affaiblissent les garanties de confirmation et ne répondent pas à l’objectif de ne perdre aucun message. Pour optimiser sans sacrifier `acks=all`, mesurer le débit, la latence, le CPU, le réseau et le taux de remplissage des batches, puis ajuster `linger.ms`, `batch.size`, la compression et le nombre de partitions selon la charge réelle.
