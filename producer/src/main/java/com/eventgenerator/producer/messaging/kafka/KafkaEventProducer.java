package com.eventgenerator.producer.messaging.kafka;

import com.eventgenerator.producer.messaging.EventProducer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

public class KafkaEventProducer implements EventProducer {

    private final KafkaProducer<String, byte[]> kafkaProducer;
    private final String topic;

    public KafkaEventProducer(KafkaProducer<String, byte[]> kafkaProducer,
                              String topic) {
        this.kafkaProducer = kafkaProducer;
        this.topic = topic;
    }

    @Override
    public void send(byte[] payload) {
        ProducerRecord<String, byte[]> record =
                new ProducerRecord<>(topic, payload);

        kafkaProducer.send(record, (metadata, exception) -> {
            if (exception != null) {
                exception.printStackTrace();
            }
        });
    }

    @Override
    public void close() {
        kafkaProducer.flush();
        kafkaProducer.close();
    }
}
