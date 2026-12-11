package com.forgeMQ.forgeMQ.Integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDateTime;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;

import com.forgeMQ.forgeMQ.Entity.*;
import com.forgeMQ.forgeMQ.Repository.*;
import com.forgeMQ.forgeMQ.Service.RetryScheduler;
import com.forgeMQ.forgeMQ.Service.ConsumerService;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest
@Testcontainers
@Transactional
class RetrySchedulerIntegrationTest {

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
    private RetryScheduler retryScheduler;

    @Autowired
    private ConsumerService consumerService;

    @Autowired
    private TopicRepository topicRepository;

    @Autowired
    private ConsumerGroupRepository consumerGroupRepository;

    @Autowired
    private ConsumerGroupTopicRepository consumerGroupTopicRepository;

    @Autowired
    private ConsumerRepository consumerRepository;

    @Autowired
    private PartitionRepository partitionRepository;

    @Autowired
    private ConsumerPartitionAssignmentRepository assignmentRepository;

    @Autowired
    private MessageRepository messageRepository;

    @Autowired
    private ConsumerMessageAttemptRepository attemptRepository;

    @Autowired
    private ConsumerGroupPartitionOffsetRepository offsetRepository;

    private Topic topic;
    private ConsumerGroup group;
    private Consumer consumer;
    private Partition partition;
    private Message message;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("retry-test-topic"));

        group = consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("retry-test-group"));

        consumerGroupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(group, topic));

        partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);
        partition = partitionRepository.saveAndFlush(partition);

        consumer = new Consumer("retry-test-consumer", topic);
        consumer.setConsumerGroup(group);
        consumer.setStatus(ConsumerStatus.ACTIVE);
        consumer.setLastHeartbeat(LocalDateTime.now());

        consumer = consumerRepository.saveAndFlush(consumer);

        ConsumerPartitionAssignment assignment =
                new ConsumerPartitionAssignment(
                        consumer, group, partition);

        assignment.setGeneration(group.getGeneration());
        assignmentRepository.saveAndFlush(assignment);

        ConsumerGroupPartitionOffset offset =
                new ConsumerGroupPartitionOffset();

        offset.setConsumerGroup(group);
        offset.setPartition(partition);
        offset.setCommittedOffset(-1L);
        offset.setLastUpdated(LocalDateTime.now());

        offsetRepository.saveAndFlush(offset);

        message = new Message(topic, "Retry this message");
        message.setPartition(partition);
        message.setPartitionOffset(0L);

        message = messageRepository.saveAndFlush(message);
    }

    private ConsumerMessageAttempt createAttempt(
            ProcessingStatus status,
            LocalDateTime nextRetryAt) {

        ConsumerMessageAttempt attempt =
                new ConsumerMessageAttempt(consumer, group, message);

        attempt.setStatus(status);
        attempt.setRetryCount(1);
        attempt.setAssignmentGeneration(group.getGeneration());
        attempt.setNextRetryAt(nextRetryAt);
        attempt.setLeaseUntil(null);

        return attemptRepository.saveAndFlush(attempt);
    }

    @Test
    void shouldMoveRetryingAttemptToReadyForRetry() {

        ConsumerMessageAttempt attempt =
                createAttempt(
                        ProcessingStatus.RETRYING,
                        LocalDateTime.now().minusSeconds(10));

        retryScheduler.processRetryScheduler();

        ConsumerMessageAttempt updated =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        assertThat(updated.getStatus())
                .isEqualTo(ProcessingStatus.READY_FOR_RETRY);
    }

    @Test
    void shouldNotRetryBeforeNextRetryTime() {

        ConsumerMessageAttempt attempt =
                createAttempt(
                        ProcessingStatus.RETRYING,
                        LocalDateTime.now().plusMinutes(5));

        retryScheduler.processRetryScheduler();

        ConsumerMessageAttempt updated =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        assertThat(updated.getStatus())
                .isEqualTo(ProcessingStatus.RETRYING);
    }

    @Test
    void shouldRedeliverMessageAfterRetryBecomesReady() {

        createAttempt(
                ProcessingStatus.READY_FOR_RETRY,
                null);

        var messages =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(messages).hasSize(1);
        assertThat(messages.get(0).getId()).isEqualTo(message.getId());

        ConsumerMessageAttempt updated =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                group.getId(), message.getId())
                        .orElseThrow();

        assertThat(updated.getStatus())
                .isEqualTo(ProcessingStatus.PROCESSING);

        assertThat(updated.getRetryCount()).isEqualTo(1);
        assertThat(updated.getNextRetryAt()).isNull();
        assertThat(updated.getLeaseUntil())
                .isAfter(LocalDateTime.now());
    }

    @Test
    void shouldNotRetryFailedMessage() {

        ConsumerMessageAttempt attempt =
                createAttempt(ProcessingStatus.FAILED, null);

        retryScheduler.processRetryScheduler();

        ConsumerMessageAttempt updated =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        assertThat(updated.getStatus())
                .isEqualTo(ProcessingStatus.FAILED);
    }
}
