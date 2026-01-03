package com.eventgenerator.consumer;

import java.util.Properties;

import org.apache.kafka.clients.consumer.KafkaConsumer;

import com.eventgenerator.consumer.config.ConsumerConfigLoader;
import com.eventgenerator.consumer.messaging.EventConsumer;
import com.eventgenerator.consumer.messaging.kafka.KafkaConsumerFactory;
import com.eventgenerator.consumer.messaging.kafka.KafkaEventConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;

public class ConsumerApplication {

    public static void main(String[] args) {
        //Most of the config is set in ConsumerConfig
        //private static ConsumerConfig config;
        
        System.out.println("Consumer is running");

        Properties properties = ConsumerConfigLoader.load("consumer.properties");
        KafkaConsumerFactory factory = new KafkaConsumerFactory();
        KafkaConsumer<String, byte[]> kafkaConsumer = factory.create(properties);
        EventConsumer eventConsumer =
                new KafkaEventConsumer(
                        kafkaConsumer,
                        properties
                );
        eventConsumer.start();
        Runtime.getRuntime().addShutdownHook(
            new Thread(eventConsumer::close)
        );

    }
}
