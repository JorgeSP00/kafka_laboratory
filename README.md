# Event Generator with Kafka

A event generation and consumption project using Apache Kafka, built with Java and native Kafka clients (no Spring Kafka). This project demonstrates deep understanding of Kafka internals, manual configuration for performance optimization, and microservices architecture. Ideal for benchmarking throughput, lag monitoring, and learning Kafka at a low level.

## Features

- **Producer Microservice**: Generates events at high speed, configurable via properties.
- **Consumer Microservice**: Consumes events with batching, commits, and lag monitoring.
- **Kafka Setup**: Single-node KRaft cluster via Docker Compose.
- **Throughput Benchmarking**: Logs real-time throughput and pending events (lag).
- **Configurable**: External properties for tuning producer/consumer settings without code changes.
- **No Frameworks**: Pure Kafka clients for educational purposes.

## Architecture

- **Producer**: Sends events (key: UUID, value: byte array) to `events-topic`.
- **Consumer**: Subscribes to `events-topic`, processes in batches, commits offsets asynchronously.
- **Kafka**: 1 broker, 1 partition (scalable to more).
- **Modules**: Separate Maven projects for producer and consumer.

## Prerequisites

- Java 11+
- Maven 3.6+
- Docker & Docker Compose

## Setup

1. **Clone the Repository**:
   ```bash
   git clone <your-repo-url>
   cd event-generator
   ```

2. **Start Kafka**:
   ```bash
   cd infra
   docker-compose up -d
   ```

3. **Build the Project**:
   ```bash
   mvn clean compile
   ```

4. **Run Producer**:
   ```bash
   mvn exec:java -Dexec.mainClass="com.eventgenerator.producer.ProducerApplication" -pl producer
   ```

5. **Run Consumer** (in another terminal):
   ```bash
   mvn exec:java -Dexec.mainClass="com.eventgenerator.consumer.ConsumerApplication" -pl consumer
   ```

## Configuration

Tune performance via properties files:

- **producer.properties**: Batch size, acks, compression, etc.
- **consumer.properties**: Fetch size, poll timeout, commit intervals, etc.

Example: Set `acks=0` for max throughput, `max.poll.records=1000` for batching.

## Benchmarking Results

- **Producer Throughput**: Up to 500k msgs/sec (limited by hardware).
- **Consumer Throughput**: Up to 200k msgs/sec with batching.
- **Lag**: Stabilizes at ~40k events; grows initially but controlled.
- **Hardware**: Tested on local machine; scale with more partitions/brokers.

## Monitoring

- Logs: Throughput every 10k messages, lag every 5 seconds.
- Kafka Tools: Use `kafka-consumer-groups --describe` for committed lag.

## Improvements for CV

- Add multiple partitions for parallelism.
- Implement parallel consumers/producers.
- Integrate metrics (Micrometer + Prometheus).
- Add tests (JUnit + EmbeddedKafka).
- Containerize apps with Docker.

## License

MIT License.