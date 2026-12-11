package com.forgeMQ.forgeMQ.Concurrency;

import com.forgeMQ.forgeMQ.DTOs.AckRequestDTO;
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

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class ConcurrentConsumerAckDifferentMessagesIntegrationTest {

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

    @Autowired
    private ConsumerGroupPartitionOffsetRepository offsetRepository;

    private ConsumerGroup group;
    private Partition partition;

    private final List<Consumer> consumers = new ArrayList<>();
    private final List<Message> messages = new ArrayList<>();

    @BeforeEach
    void setUp() {

        String suffix = UUID.randomUUID().toString();

        Topic topic = topicRepository.saveAndFlush(
                new Topic("ack-different-" + suffix));

        group = groupRepository.saveAndFlush(
                new ConsumerGroup("ack-group-" + suffix));

        groupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(group, topic));

        partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);
        partition = partitionRepository.saveAndFlush(partition);

        for (int i = 0; i < 3; i++) {

            Consumer consumer =
                    new Consumer("consumer-" + i + "-" + suffix, topic);

            consumer.setConsumerGroup(group);

            consumer = consumerRepository.saveAndFlush(consumer);

            consumers.add(consumer);

            ConsumerPartitionAssignment assignment =
                    new ConsumerPartitionAssignment(
                            consumer, group, partition);

            assignment.setGeneration(group.getGeneration());

            assignmentRepository.saveAndFlush(assignment);

            Message message =
                    new Message(topic, "Message " + i);

            message.setPartition(partition);
            message.setPartitionOffset((long) i);

            message = messageRepository.saveAndFlush(message);

            messages.add(message);

            ConsumerMessageAttempt attempt =
                    new ConsumerMessageAttempt(
                            consumer, group, message);

            attempt.setStatus(ProcessingStatus.PROCESSING);

            attempt.setAssignmentGeneration(group.getGeneration());

            attempt.setLeaseUntil(
                    LocalDateTime.now().plusSeconds(30));

            attemptRepository.saveAndFlush(attempt);
        }

        ConsumerGroupPartitionOffset offset =
                new ConsumerGroupPartitionOffset();

        offset.setConsumerGroup(group);
        offset.setPartition(partition);
        offset.setCommittedOffset(-1L);
        offset.setLastUpdated(LocalDateTime.now());

        offsetRepository.saveAndFlush(offset);
    }

    @Test
    void shouldAdvanceCommittedOffsetAfterConcurrentAcknowledgements()
            throws Exception {

        int threadCount = 3;

        ExecutorService executor =
                Executors.newFixedThreadPool(threadCount);

        CountDownLatch readyLatch =
                new CountDownLatch(threadCount);

        CountDownLatch startLatch =
                new CountDownLatch(1);

        try {

            List<Future<Void>> futures = new ArrayList<>();

            for (int i = 0; i < threadCount; i++) {

                final int index = i;

                Future<Void> future = executor.submit(() -> {

                    readyLatch.countDown();

                    startLatch.await();

                    AckRequestDTO request = new AckRequestDTO();

                    request.setMessageId(
                            messages.get(index).getId());

                    request.setGeneration(group.getGeneration());

                    consumerService.acknowledgeMessages(
                            consumers.get(index).getId(), request);

                    return null;
                });

                futures.add(future);
            }

            assertThat(readyLatch.await(15, TimeUnit.SECONDS))
                    .isTrue();

            startLatch.countDown();

            for (Future<Void> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }

            // Verify all attempts are ACKED.
            for (Message message : messages) {

                ConsumerMessageAttempt attempt =
                        attemptRepository
                                .findByConsumerGroupIdAndMessageId(
                                        group.getId(), message.getId())
                                .orElseThrow();

                assertThat(attempt.getStatus())
                        .isEqualTo(ProcessingStatus.ACKED);
            }

            // Verify committed offset reached the last message.
            ConsumerGroupPartitionOffset offset =
                    offsetRepository
                            .findByConsumerGroupAndPartition(
                                    group, partition)
                            .orElseThrow();

            assertThat(offset.getCommittedOffset())
                    .isEqualTo(2L);

        } finally {

            executor.shutdownNow();

            assertThat(executor.awaitTermination(
                    10, TimeUnit.SECONDS)).isTrue();
        }
    }
}