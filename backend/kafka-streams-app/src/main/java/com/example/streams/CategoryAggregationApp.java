package com.example.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class CategoryAggregationApp {

    private static final String INPUT_TOPIC = "json-topic";
    private static final String OUTPUT_TOPIC = "category-aggregates";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String APPLICATION_ID = "category-agg-streams-app";
    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> productsStream = builder.stream(INPUT_TOPIC, Consumed.with(Serdes.String(), Serdes.String()));

        KTable<String, Double> categoryTotals = productsStream
                .mapValues(json -> {
                    try {
                        Map<String, Object> product = objectMapper.readValue(json, Map.class);
                        String category = (String) product.get("category");
                        double price = ((Number) product.get("price")).doubleValue();
                        // encode as "category|price" so value stays a String
                        return category + "|" + price;
                    } catch (Exception e) {
                        return "unknown|0.0";
                    }
                })
                .groupBy(
                        (key, value) -> value.split("\\|")[0],
                        Grouped.with(Serdes.String(), Serdes.String())
                )
                .aggregate(
                        () -> 0.0,
                        (key, value, aggregate) -> aggregate + Double.parseDouble(value.split("\\|")[1]),
                        Materialized.as("category-totals-store")
                );

        categoryTotals.toStream().to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.Double()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            latch.countDown();
        }));

        System.out.println("Starting Category Aggregation Streams app...");
        streams.start();
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}