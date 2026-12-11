package com.forgeMQ.forgeMQ.Concurrency;

import com.forgeMQ.forgeMQ.Entity.*;
import com.forgeMQ.forgeMQ.Repository.*;
import com.forgeMQ.forgeMQ.Service.ConsumerService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class ConcurrentConsumerFetchingIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:18")
                    .withDatabaseName("forgemq_test")
                    .withUsername("test")
                    .withPassword("test");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name",
                postgres::getDriverClassName);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
    }

    @Autowired
    private ConsumerService consumerService;

    @Autowired
    private TopicRepository topicRepository;

    @Autowired
    private PartitionRepository partitionRepository;

    @Autowired
    private ConsumerGroupRepository groupRepository;

    @Autowired
    private ConsumerGroupTopicRepository groupTopicRepository;

    @Autowired
    private ConsumerRepository consumerRepository;

    @Autowired
    private ConsumerPartitionAssignmentRepository assignmentRepository;

    @Autowired
    private MessageRepository messageRepository;

    @Autowired
    private ConsumerMessageAttemptRepository attemptRepository;

    private Consumer consumer;
    private ConsumerGroup group;
    private Message message;

    @BeforeEach
    void setUp() {

        String suffix = UUID.randomUUID().toString();

        Topic topic = topicRepository.saveAndFlush(
                new Topic("concurrent-fetch-" + suffix));

        group = groupRepository.saveAndFlush(
                new ConsumerGroup("fetch-group-" + suffix));

        groupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(group, topic));

        Partition partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);

        partition = partitionRepository.saveAndFlush(partition);

        consumer = new Consumer("consumer-" + suffix, topic);
        consumer.setConsumerGroup(group);

        consumer = consumerRepository.saveAndFlush(consumer);

        ConsumerPartitionAssignment assignment =
                new ConsumerPartitionAssignment(
                        consumer, group, partition);

        assignment.setGeneration(group.getGeneration());

        assignmentRepository.saveAndFlush(assignment);

        message = new Message(topic, "Concurrent test message");
        message.setPartition(partition);
        message.setPartitionOffset(0L);

        message = messageRepository.saveAndFlush(message);
    }

    @Test
    void shouldPreventDuplicateDeliveryDuringConcurrentFetching()
            throws Exception {

        int requestCount = 2;

        ExecutorService executor =
                Executors.newFixedThreadPool(requestCount);

        CountDownLatch readyLatch =
                new CountDownLatch(requestCount);

        CountDownLatch startLatch =
                new CountDownLatch(1);

        try {

            List<Future<List<Message>>> futures =
                    new java.util.ArrayList<>();

            for (int i = 0; i < requestCount; i++) {

                Future<List<Message>> future =
                        executor.submit(() -> {

                            readyLatch.countDown();

                            startLatch.await();

                            return consumerService
                                    .getMessagesForConsumer(
                                            consumer.getId());
                        });

                futures.add(future);
            }

            // Wait until both requests are ready
            assertThat(readyLatch.await(15, TimeUnit.SECONDS))
                    .isTrue();

            // Start both requests simultaneously
            startLatch.countDown();

            List<Message> result1 =
                    futures.get(0).get(30, TimeUnit.SECONDS);

            List<Message> result2 =
                    futures.get(1).get(30, TimeUnit.SECONDS);

            // Exactly one request should receive the message
            int totalDelivered =
                    result1.size() + result2.size();

            assertThat(totalDelivered).isEqualTo(1);

            // Verify the received message
            List<Message> receivedMessages =
                    new java.util.ArrayList<>();

            receivedMessages.addAll(result1);
            receivedMessages.addAll(result2);

            assertThat(receivedMessages.get(0).getId())
                    .isEqualTo(message.getId());

            // Verify only one processing attempt exists
            ConsumerMessageAttempt attempt =
                    attemptRepository
                            .findByConsumerGroupIdAndMessageId(
                                    group.getId(), message.getId())
                            .orElseThrow();

            assertThat(attempt.getStatus())
                    .isEqualTo(ProcessingStatus.PROCESSING);

            assertThat(attemptRepository.count())
                    .isEqualTo(1);

        } finally {

            executor.shutdownNow();

            assertThat(executor.awaitTermination(
                    10, TimeUnit.SECONDS)).isTrue();
        }
    }
}
