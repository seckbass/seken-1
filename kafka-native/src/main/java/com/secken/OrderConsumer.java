package com.secken;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class OrderConsumer {

    public static void main(String[] args) {
        String groupId = args.length > 0 ? args[0] : "order-service";

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                "localhost:29092,localhost:39092,localhost:49092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");   // earliest, latest, none
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // commit manuel
        //props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 10_000);  // 10s de délai max entre 2 poll() avant d'être considéré comme mort
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5); // max 5 messages par poll() pour simuler un traitement long

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // Arrêt propre : wakeup() est la SEULE méthode thread-safe du consumer
        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Arrêt demandé, wakeup()...");
            consumer.wakeup();
            try { mainThread.join(); } catch (InterruptedException ignored) {}
        }));

        try {
            consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(java.util.Collection<org.apache.kafka.common.TopicPartition> parts) {
                    System.out.println(">>> REVOKED : " + parts);
                    consumer.commitSync();   // on sauvegarde avant de perdre les partitions
                }
                @Override
                public void onPartitionsAssigned(java.util.Collection<org.apache.kafka.common.TopicPartition> parts) {
                    System.out.println(">>> ASSIGNED : " + parts);
                }
            });

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> r : records) {
                    System.out.printf("[%s] key=%s partition=%d offset=%d value=%s%n",
                            groupId, r.key(), r.partition(), r.offset(), r.value());
                    process(r);
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();   // at-least-once : traitement PUIS commit
                }
            }
        } catch (WakeupException e) {
            // attendu lors de l'arrêt
        } finally {
            consumer.close();   // quitte le groupe proprement, donc rebalance immédiat
            System.out.println("Consumer fermé.");
        }
    }

    private static void process(ConsumerRecord<String, String> r) {
        // simulation de traitement métier
        try {
            Thread.sleep(3000); // 3s de traitement
        } catch (InterruptedException ignored) {}
    }
}