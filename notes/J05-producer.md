# Kafka — Producer

## Chemin d’un message

```text
Application
   │ send(record)
   ▼
Sérialiseur (clé et valeur)
   ▼
Partitionneur (choisit la partition)
   ▼
RecordAccumulator (ajoute le record au batch de cette partition)
   ▼
Thread Sender (envoie les batches prêts au broker leader)
   ▼
Broker (écrit le batch et traite la demande selon acks)
   │
   └── acquittement ou erreur ──► Thread Sender ──► callback
```

1. L’application appelle `send(record)`. L’appel est asynchrone : il place normalement le record dans le processus d’envoi et ne signifie pas que le broker l’a déjà écrit.
2. Le producteur sérialise la clé et la valeur en octets. Une erreur de sérialisation est signalée au producteur et n’est pas corrigée par une nouvelle tentative réseau.
3. Le partitionneur choisit la partition. Une partition explicitement indiquée est respectée ; sinon, le partitionneur peut notamment utiliser la clé ou répartir les records sans clé.
4. Le record est ajouté au batch de la partition dans le `RecordAccumulator`. `batch.size` et `linger.ms` influencent le regroupement et le moment où un batch devient prêt.
5. Le thread d’E/S interne, appelé **Sender**, envoie les batches au broker leader des partitions concernées. Il peut réessayer certaines erreurs selon la configuration et la nature de l’erreur.
6. Le broker répond après le niveau de traitement défini par `acks`. Le Sender reçoit l’acquittement ou l’erreur et invoque le callback, s’il a été fourni, avec les métadonnées du record ou l’exception.

Le callback s’exécute de façon asynchrone, généralement sur le thread du Sender : il doit donc rester rapide et ne pas bloquer ce thread. La réussite du callback correspond à l’acquittement demandé par `acks`, pas nécessairement à une synchronisation physique sur disque.

## Les trois modes d’envoi

Les trois modes décrivent la façon dont le code applicatif attend (ou non) le résultat de `send()`. Ils ne remplacent pas le réglage `acks`, qui détermine le niveau d’acquittement demandé au broker (voir la section suivante).

| Mode | Exemple | Avantages | Inconvénients |
|---|---|---|---|
| **Fire-and-forget** | `producer.send(record);` | Code simple ; l’application ne bloque pas et peut obtenir un débit élevé. | Le code ne traite pas directement le résultat de chaque envoi ; une erreur asynchrone peut passer inaperçue si elle n’est pas suivie autrement. |
| **Synchrone** | `producer.send(record).get();` | Le résultat ou l’exception est disponible avant de continuer ; gestion simple des erreurs au point d’envoi. | `get()` bloque le thread jusqu’au résultat, augmente la latence et peut réduire le débit si les envois ne sont pas parallélisés. |
| **Asynchrone avec callback** | `producer.send(record, callback);` | N’attend pas le résultat dans le thread appelant ; permet de traiter succès/échec et les métadonnées ; bon débit. | La gestion des erreurs est plus complexe ; le callback doit rester rapide car il s’exécute généralement sur le thread du Sender. |

Exemple de callback asynchrone :

```java
producer.send(record, (metadata, exception) -> {
    if (exception != null) {
        // Journaliser ou traiter l’échec final
        return;
    }
    // metadata contient notamment le topic, la partition et l’offset
});
```

## Les trois modes d’acquittement (`acks`)

Ces modes sont définis par la configuration `acks` du producteur. Ils règlent le moment où le broker acquitte l’écriture et constituent le compromis classique entre latence, disponibilité et durabilité.

| Mode | Quand le broker acquitte | Avantages | Inconvénients |
|---|---|---|---|
| `acks=0` | Le producteur n’attend aucun acquittement du broker. | Latence minimale et débit potentiellement élevé ; moins d’attente de réponse. | Aucune confirmation que le broker a reçu ou écrit le record ; perte possible sans détection par l’application ; les retries ne peuvent pas réparer une perte non détectée. |
| `acks=1` | Le leader acquitte après avoir écrit le record dans son journal local, sans attendre les répliques. | Bon compromis de latence ; confirmation par le leader. | Si le leader tombe avant la réplication, le record acquitté peut être perdu lors d’une nouvelle élection. |
| `acks=all` (ou `-1`) | Le leader attend que toutes les répliques actuellement dans l’ISR aient confirmé l’écriture. | Meilleure durabilité parmi ces modes ; adapté aux écritures importantes, surtout avec `min.insync.replicas` configuré. | Latence supérieure et écriture refusée si le nombre de répliques synchronisées est inférieur à `min.insync.replicas`. `all` signifie toutes les répliques de l’ISR, pas nécessairement toutes les répliques configurées pour le topic. |

`acks=all` s’utilise souvent avec `min.insync.replicas` pour imposer un nombre minimal de répliques disponibles. Ce paramètre ne force pas à lui seul le producteur à demander `acks=all`.

## Exemples d’erreurs

Une erreur **rétriable** peut être résolue en réessayant, par exemple après une interruption réseau ou un changement de leader. Les tentatives effectives dépendent de la configuration du producteur (notamment `retries` et `delivery.timeout.ms`) et restent bornées par le délai de livraison.

### Erreurs rétriables

- `NetworkException` : problème réseau temporaire entre le producteur et le broker.
- `NotLeaderOrFollowerException` : le broker contacté n’est plus le leader approprié ; les métadonnées peuvent être actualisées et la requête renvoyée au bon broker.
- `NotEnoughReplicasException` : le nombre de répliques dans l’ISR est insuffisant pour satisfaire la demande ; une nouvelle tentative peut réussir si l’ISR se rétablit avant l’expiration du délai.

### Erreurs non rétriables

- `RecordTooLargeException` : le record ou le batch dépasse une limite de taille ; il faut réduire la taille ou ajuster la configuration concernée.
- `SerializationException` : la clé ou la valeur ne peut pas être sérialisée avec le sérialiseur configuré ; il faut corriger les données ou le sérialiseur.
- `AuthorizationException` : le client n’a pas les droits requis ; il faut corriger les ACL ou l’identité utilisée.

Réessayer une erreur non rétriable avec les mêmes données et la même configuration ne la résout pas. Dans tous les cas, l’application doit traiter l’échec final signalé par le callback ou par une exception lors de l’envoi bloquant.
