package com.eventgenerator.consumer.messaging.kafka;

import java.util.Properties;

import org.apache.kafka.clients.consumer.KafkaConsumer;

public class KafkaConsumerFactory {

    public KafkaConsumer<String, byte[]> create(Properties kafkaProperties) {
        return new KafkaConsumer<>(kafkaProperties);
    }
}
