package com.eventgenerator.consumer.messaging.kafka;

import com.eventgenerator.consumer.messaging.EventConsumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import org.apache.kafka.common.TopicPartition;

public class KafkaEventConsumer implements EventConsumer {

    private final KafkaConsumer<String, byte[]> kafkaConsumer;
    private final String topic;
    private final long pollTimeoutMs;
    private volatile boolean running = true;
    private final long commitEveryMessages;
    private final long commitEveryMs;

    public KafkaEventConsumer(KafkaConsumer<String, byte[]> kafkaConsumer,
                              Properties properties) {
        this.kafkaConsumer = kafkaConsumer;
        this.topic = properties.getProperty("consumer.topic");
        this.pollTimeoutMs = Long.parseLong(
                properties.getProperty("consumer.poll.timeout.ms", "10000")
        );
        this.commitEveryMessages = Long.parseLong(
                properties.getProperty("consumer.commit.every.messages", "5000000")
        );
        this.commitEveryMs = Long.parseLong(
                properties.getProperty("consumer.commit.every.ms", "5000")
        );
    }

    @Override
    public void start() {
        kafkaConsumer.subscribe(Collections.singletonList(topic));
        long messagesSinceLastCommit = 0;
        long lastCommitTime = System.currentTimeMillis();
        getTotalLag();
        while (running) {
            ConsumerRecords<String, byte[]> records =
                    kafkaConsumer.poll(Duration.ofMillis(pollTimeoutMs));

            int batchSize = records.count();
            if (batchSize == 0) {
                continue;
            }

            messagesSinceLastCommit += batchSize;

            // Commit offsets
            if (messagesSinceLastCommit >= commitEveryMessages ||
                System.currentTimeMillis() - lastCommitTime >= commitEveryMs) {
                System.out.println("Consumer throughput: " + (messagesSinceLastCommit * 1000 / (System.currentTimeMillis() - lastCommitTime)) + " msgs/sec");
                System.out.println("Pending events (lag): " + getTotalLag());
                kafkaConsumer.commitAsync();
                messagesSinceLastCommit = 0;
                lastCommitTime = System.currentTimeMillis();
            }
        }
    }

    private long getTotalLag() {
        long totalLag = 0;
        for (TopicPartition tp : kafkaConsumer.assignment()) {
            totalLag += kafkaConsumer.endOffsets(Collections.singleton(tp)).get(tp) -
                        kafkaConsumer.position(tp);
        }
        return totalLag;
    }

    @Override
    public void close() {
        kafkaConsumer.unsubscribe();
        kafkaConsumer.close();
    }
}
