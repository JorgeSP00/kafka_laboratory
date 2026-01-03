package com.eventgenerator.producer.messaging;

public interface EventProducer {
    void send(byte[] payload);
    void close();
}
