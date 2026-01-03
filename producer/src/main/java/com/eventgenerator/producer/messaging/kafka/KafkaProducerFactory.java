package com.eventgenerator.producer.messaging.kafka;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;

public class KafkaProducerFactory {

    public KafkaProducer<String, byte[]> create(Properties kafkaProperties) {
        return new KafkaProducer<>(kafkaProperties);
    }
}
