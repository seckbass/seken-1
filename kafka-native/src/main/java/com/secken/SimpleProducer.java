package com.secken;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;

public class SimpleProducer {

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                "localhost:29092,localhost:39092,localhost:49092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        //props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 3000096);
        //props.put(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, 30000096);

        props.put(ProducerConfig.ACKS_CONFIG, "all");
//        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
//        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
//        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
//        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 64 * 1024);
//        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        try(KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            // 1. Fire-and-forget : aucune garantie, aucune information
            //producer.send(new ProducerRecord<>("orders", "client-1", "fire-and-forget"));

            // 2. Synchrone : bloque jusqu'à l'acquittement (lent, mais simple)
//            RecordMetadata md = producer
//                    .send(new ProducerRecord<>("orders", "client-2", "x".repeat(2_000_000)))
//                    .get();
//            System.out.printf("SYNC -> partition=%d offset=%d%n", md.partition(), md.offset());

            // 3. Asynchrone avec callback : la méthode utilisée en production
            for (int i = 0; i < 10; i++) {
                String key = "client-" + (i % 5);
                producer.send(new ProducerRecord<>("orders", key, "commande-" + i),
                        (metadata, exception) -> {
                            if (exception != null) {
                                System.err.println("ERREUR : " + exception.getMessage());
                            } else {
                                try {
                                    // Thread.sleep(500);
                                    System.out.printf("ASYNC key=%s -> partition=%d offset=%d%n",
                                            key, metadata.partition(), metadata.offset());
                                } catch (Exception ignored){

                                }

                            }
                        });
            }
            producer.flush(); // force l'envoi des messages en buffer
        }
    }
}