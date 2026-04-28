package com.example.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Consumed;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class WordCountApp {

    private static final String INPUT_TOPIC = "text-input";
    private static final String OUTPUT_TOPIC = "word-count-output";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String APPLICATION_ID = "wordcount-streams-app";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> textLines = builder.stream(INPUT_TOPIC, Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> grouped = textLines
                .flatMapValues(text -> java.util.Arrays.asList(text.toLowerCase().split("\\W+")))
                .groupBy((key, word) -> word);

        KTable<String, Long> wordCounts = grouped.count(Materialized.as("word-counts-store"));

        wordCounts.toStream().to(OUTPUT_TOPIC);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down streams...");
            streams.close();
            latch.countDown();
        }));

        System.out.println("Starting Kafka Streams word count app...");
        System.out.println("Reading from: " + INPUT_TOPIC);
        System.out.println("Writing to: " + OUTPUT_TOPIC);

        streams.start();
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}