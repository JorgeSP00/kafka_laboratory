package com.eventgenerator.producer;

import com.eventgenerator.producer.service.ProducerService;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;

import com.eventgenerator.producer.config.ProducerConfigLoader;
import com.eventgenerator.producer.messaging.EventProducer;
import com.eventgenerator.producer.messaging.kafka.KafkaEventProducer;
import com.eventgenerator.producer.messaging.kafka.KafkaProducerFactory;

public class ProducerApplication {

    public static void main(String[] args) {
        //Most of the config is set in ProducerConfig
        //ProducerConfig config;
        System.out.println("Producer is running");

        Properties properties = ProducerConfigLoader.load("producer.properties");
        KafkaProducerFactory factory = new KafkaProducerFactory();
        KafkaProducer<String, byte[]> kafkaProducer = factory.create(properties);
        EventProducer eventProducer =
                new KafkaEventProducer(
                        kafkaProducer,
                        properties.getProperty("producer.topic")
                );

        ProducerService producer = new ProducerService(eventProducer);
        producer.start();

        Runtime.getRuntime().addShutdownHook(
            new Thread(producer::stop)
        );
    }
}
