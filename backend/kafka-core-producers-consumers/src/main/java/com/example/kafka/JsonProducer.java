package com.example.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

public class JsonProducer {

    private static final String TOPIC = "json-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            Random random = new Random();
            String[] categories = {"electronics", "clothing", "food", "books"};
            int count = 0;
            while (count < 50) {
                Product product = new Product(
                        "prod-" + count,
                        "Product " + count,
                        categories[random.nextInt(categories.length)],
                        10.0 + random.nextDouble() * 100.0
                );
                String json = objectMapper.writeValueAsString(product);
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, product.id(), json);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.out.println("Error: " + exception.getMessage());
                    } else {
                        System.out.println("Sent: " + product.name());
                    }
                });
                count++;
                Thread.sleep(200);
            }
            producer.flush();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

class Product {
    private String id;
    private String name;
    private String category;
    private double price;

    public Product() {}

    public Product(String id, String name, String category, double price) {
        this.id = id;
        this.name = name;
        this.category = category;
        this.price = price;
    }

    public String id() { return id; }
    public String name() { return name; }
    public String category() { return category; }
    public double price() { return price; }
}