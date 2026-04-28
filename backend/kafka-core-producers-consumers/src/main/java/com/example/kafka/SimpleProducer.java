package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

public class SimpleProducer {

    private static final String TOPIC = "test-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            Random random = new Random();
            int count = 0;
            while (count < 100) {
                String key = "key-" + random.nextInt(10);
                String value = "message-" + count + "-" + System.currentTimeMillis();
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, value);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.out.println("Error sending record: " + exception.getMessage());
                    } else {
                        System.out.printf("Sent record to partition %d at offset %d%n",
                                metadata.partition(), metadata.offset());
                    }
                });
                count++;
                Thread.sleep(100);
            }
            producer.flush();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}