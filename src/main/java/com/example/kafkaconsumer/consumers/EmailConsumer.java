package com.example.kafkaconsumer.consumers;

import com.example.kafkaconsumer.events.EmailEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class EmailConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final RedisClient redisClient;
    private final StatefulRedisConnection<String, String> redisConnection;
    private final ExecutorService virtualThreadExecutor;
    private final ObjectMapper objectMapper;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final String topic;

    public EmailConsumer(String bootstrapServers, String groupId, String redisUri, String topic) {
        this.topic = topic;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId); // All scaling instances share this group ID
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // Manual offset management combined with dynamic group tracking
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Co-operative sticky assignor reduces rebalance storms when adding/removing consumer instances
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());

        this.consumer = new KafkaConsumer<>(props);
        this.redisClient = RedisClient.create(redisUri);
        this.redisConnection = redisClient.connect();
        this.objectMapper = new ObjectMapper();
        this.virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();
    }

    public void start() {
        // Use subscribe() to let Kafka scale partitions dynamically across instances
        this.consumer.subscribe(Collections.singletonList(this.topic));

        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
        System.out.printf("[START] Dynamic Consumer Group worker listening to topic: %s%n", topic);

        try {
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));

                for (ConsumerRecord<String, String> record : records) {
                    // Instantly offload execution to Project Loom Virtual Threads
                    virtualThreadExecutor.submit(() -> processRecord(record));
                }
            }
        } catch (Exception e) {
            System.err.println("Exception inside poll loop: " + e.getMessage());
        } finally {
            cleanup();
        }
    }

    private void processRecord(ConsumerRecord<String, String> record) {
        RedisCommands<String, String> syncCommands = redisConnection.sync();
        EmailEvent event;

        try {
            event = objectMapper.readValue(record.value(), EmailEvent.class);
        } catch (Exception e) {
            System.err.printf("[DLQ] Poison pill payload found at partition %d, offset %d.%n", record.partition(), record.offset());
            routeToDLQ(record);
            commitOffsetSync(record);
            return;
        }

        // Global unique idempotency check via Redis
        String redisKey = "notif_id:" + event.requestId();
        String result = syncCommands.set(redisKey, "PROCESSING", SetArgs.Builder.nx().ex(86400));

        if (result == null) {
            String currentStatus = syncCommands.get(redisKey);
            if ("SENT".equals(currentStatus)) {
                System.out.printf("[IDEMPOTENCY] Duplicate request %s safely bypassed.%n", event.requestId());
                commitOffsetSync(record);
                return;
            }
            return; // In-flight elsewhere, skip thread execution
        }

        // Execute outbound network notification
        boolean isSent = sendEmail(event);
        if (isSent) {
            syncCommands.set(redisKey, "SENT", SetArgs.Builder.ex(86400));
        } else {
            System.err.printf("[FAILURE] Outbound failure for request %s. Dropping to DLQ.%n", event.requestId());
            syncCommands.set(redisKey, "FAILED", SetArgs.Builder.ex(86400));
            routeToDLQ(record);
        }

        // Sequentially commit the offset on its home partition
        commitOffsetSync(record);
    }

    private boolean sendEmail(EmailEvent event) {
        try {
            // Simulated HTTP call execution to your downstream delivery client (SendGrid/SES)
            Thread.sleep(80);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void commitOffsetSync(ConsumerRecord<String, String> record) {
        try {
            TopicPartition partition = new TopicPartition(record.topic(), record.partition());
            OffsetAndMetadata offset = new OffsetAndMetadata(record.offset() + 1);
            consumer.commitSync(Collections.singletonMap(partition, offset));
        } catch (Exception e) {
            System.err.printf("[COMMIT ERROR] Failed processing offset %d on partition %d: %s%n",
                    record.offset(), record.partition(), e.getMessage());
        }
    }

    private void routeToDLQ(ConsumerRecord<String, String> record) {
        // Implement KafkaProducer dispatching record.value() to "EMAIL_DLQ" topic
    }

    public void shutdown() {
        System.out.println("[SHUTDOWN] Terminating polling loop cleanly...");
        running.set(false);
    }

    private void cleanup() {
        try {
            virtualThreadExecutor.shutdown();
            virtualThreadExecutor.awaitTermination(10, TimeUnit.SECONDS);
            consumer.close();
            redisConnection.close();
            redisClient.shutdown();
            System.out.println("[STOP] All network and consumer thread resources dropped gracefully.");
        } catch (Exception e) {
            System.err.println("Error completing graceful termination: " + e.getMessage());
        }
    }

    public static void main(String[] args) {
        // Deploy multiple instances of this main runner. Kafka will seamlessly split topic partitions.
        EmailConsumer worker = new EmailConsumer(
                "localhost:9092",
                "email-shared-scaling-group",
                "redis://localhost:6379",
                "EMAIL"
        );
        worker.start();
    }
}