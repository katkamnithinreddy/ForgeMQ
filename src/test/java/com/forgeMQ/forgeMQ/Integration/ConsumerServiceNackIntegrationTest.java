package com.forgeMQ.forgeMQ.Integration;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.forgeMQ.forgeMQ.DTOs.AckRequestDTO;
import com.forgeMQ.forgeMQ.Entity.Consumer;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupPartitionOffset;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupTopic;
import com.forgeMQ.forgeMQ.Entity.ConsumerMessageAttempt;
import com.forgeMQ.forgeMQ.Entity.ConsumerPartitionAssignment;
import com.forgeMQ.forgeMQ.Entity.ConsumerStatus;
import com.forgeMQ.forgeMQ.Entity.DeadLetterQueue;
import com.forgeMQ.forgeMQ.Entity.Message;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.ProcessingStatus;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupPartitionOffsetRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupTopicRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerMessageAttemptRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerPartitionAssignmentRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerRepository;
import com.forgeMQ.forgeMQ.Repository.DeadLetterQueueRepository;
import com.forgeMQ.forgeMQ.Repository.MessageRepository;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;
import com.forgeMQ.forgeMQ.Service.ConsumerService;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerServiceNackIntegrationTest {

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
    private ConsumerGroupPartitionOffsetRepository offsetRepository;

    @Autowired
    private MessageRepository messageRepository;

    @Autowired
    private ConsumerMessageAttemptRepository attemptRepository;

    @Autowired
    private DeadLetterQueueRepository deadLetterQueueRepository;

    private Topic topic;
    private ConsumerGroup consumerGroup;
    private Consumer consumer;
    private Partition partition;
    private Message message;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("nack-test-topic"));

        consumerGroup = consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("nack-test-group"));

        consumerGroupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(consumerGroup, topic));

        partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);
        partition = partitionRepository.saveAndFlush(partition);

        consumer = new Consumer("nack-test-consumer", topic);
        consumer.setConsumerGroup(consumerGroup);
        consumer.setStatus(ConsumerStatus.ACTIVE);
        consumer.setLastHeartbeat(LocalDateTime.now());
        consumer = consumerRepository.saveAndFlush(consumer);

        ConsumerPartitionAssignment assignment =
                new ConsumerPartitionAssignment(
                        consumer, consumerGroup, partition);

        assignment.setGeneration(consumerGroup.getGeneration());
        assignmentRepository.saveAndFlush(assignment);

        ConsumerGroupPartitionOffset offset =
                new ConsumerGroupPartitionOffset();

        offset.setConsumerGroup(consumerGroup);
        offset.setPartition(partition);
        offset.setCommittedOffset(-1L);
        offset.setLastUpdated(LocalDateTime.now());

        offsetRepository.saveAndFlush(offset);

        message = new Message(topic, "Hello ForgeMQ NACK");
        message.setPartition(partition);
        message.setPartitionOffset(0L);
        message = messageRepository.saveAndFlush(message);
    }

    private ConsumerMessageAttempt createAttempt(int retryCount) {

        ConsumerMessageAttempt attempt =
                new ConsumerMessageAttempt(
                        consumer, consumerGroup, message);

        attempt.setStatus(ProcessingStatus.PROCESSING);
        attempt.setRetryCount(retryCount);
        attempt.setAssignmentGeneration(consumerGroup.getGeneration());
        attempt.setLeaseUntil(LocalDateTime.now().plusSeconds(30));

        return attemptRepository.saveAndFlush(attempt);
    }

    private AckRequestDTO createNackRequest() {

        AckRequestDTO request = new AckRequestDTO();

        request.setMessageId(message.getId());
        request.setGeneration(consumerGroup.getGeneration());
        request.setErrorMessage("Consumer processing failed");

        return request;
    }

    @Test
    void shouldNackMessageAndScheduleRetry() {

        ConsumerMessageAttempt attempt = createAttempt(0);

        consumerService.negativeAcknowledgeMessages(
                consumer.getId(), createNackRequest());

        ConsumerMessageAttempt updated =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        assertThat(updated.getStatus())
                .isEqualTo(ProcessingStatus.RETRYING);

        assertThat(updated.getRetryCount()).isEqualTo(1);

        assertThat(updated.getNextRetryAt())
                .isAfter(LocalDateTime.now());

        assertThat(updated.getLastErrorMessage())
                .isEqualTo("Consumer processing failed");

        assertThat(updated.getLeaseUntil()).isNull();
    }

    @Test
    void shouldIncreaseRetryCountOnRepeatedNack() {

        ConsumerMessageAttempt attempt = createAttempt(2);

        consumerService.negativeAcknowledgeMessages(
                consumer.getId(), createNackRequest());

        ConsumerMessageAttempt updated =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        assertThat(updated.getRetryCount()).isEqualTo(3);

        assertThat(updated.getStatus())
                .isEqualTo(ProcessingStatus.RETRYING);
    }

    @Test
    void shouldMoveMessageToDLQAfterMaximumRetries() {

        ConsumerMessageAttempt attempt = createAttempt(6);

        consumerService.negativeAcknowledgeMessages(
                consumer.getId(), createNackRequest());

        ConsumerMessageAttempt updated =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        assertThat(updated.getStatus())
                .isEqualTo(ProcessingStatus.FAILED);

        assertThat(deadLetterQueueRepository.count()).isEqualTo(1);

        DeadLetterQueue dlq =
                deadLetterQueueRepository.findAll().get(0);

        assertThat(dlq.getMessage().getId())
                .isEqualTo(message.getId());

        assertThat(dlq.getConsumer().getId())
                .isEqualTo(consumer.getId());

        assertThat(dlq.getRetryCount()).isEqualTo(5);

        assertThat(dlq.getReason())
                .isEqualTo("Consumer processing failed");
    }

    @Test
    void shouldClearLeaseAfterNack() {

        ConsumerMessageAttempt attempt = createAttempt(0);

        assertThat(attempt.getLeaseUntil()).isNotNull();

        consumerService.negativeAcknowledgeMessages(
                consumer.getId(), createNackRequest());

        ConsumerMessageAttempt updated =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        assertThat(updated.getLeaseUntil()).isNull();
    }
}
