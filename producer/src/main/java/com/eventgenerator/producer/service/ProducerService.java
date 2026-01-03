package com.eventgenerator.producer.service;

import java.util.concurrent.atomic.AtomicLong;

import com.eventgenerator.producer.messaging.EventProducer;

public class ProducerService {

    private final EventProducer eventProducer;

    public ProducerService(EventProducer eventProducer) {
        this.eventProducer = eventProducer;
    }

    public void start() {
        AtomicLong counter = new AtomicLong();
        long startTime = System.currentTimeMillis();
        byte[] payload = "x".getBytes();
        while (true) {
            eventProducer.send(payload);
            long c = counter.incrementAndGet();
            if (c > 1000000) {
                long elapsed = System.currentTimeMillis() - startTime;
                System.out.println("Producer throughput: " + (c * 1000 / elapsed) + " msgs/sec");
                counter.set(0);
                startTime = System.currentTimeMillis();
            }
        }
    }

    public void stop() {
        eventProducer.close();
    }
}
