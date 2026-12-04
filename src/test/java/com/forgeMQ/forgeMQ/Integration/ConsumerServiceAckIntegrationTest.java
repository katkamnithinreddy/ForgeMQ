package com.forgeMQ.forgeMQ.Integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.LocalDateTime;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;

import com.forgeMQ.forgeMQ.DTOs.AckRequestDTO;
import com.forgeMQ.forgeMQ.Entity.*;
import com.forgeMQ.forgeMQ.Repository.*;
import com.forgeMQ.forgeMQ.Service.ConsumerService;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerServiceAckIntegrationTest {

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

    private Topic topic;
    private ConsumerGroup consumerGroup;
    private Consumer consumer;
    private Partition partition;
    private Message message;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("ack-test-topic"));

        consumerGroup = consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("ack-test-group"));

        consumerGroupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(consumerGroup, topic));

        partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);
        partition = partitionRepository.saveAndFlush(partition);

        consumer = new Consumer("ack-test-consumer", topic);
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

        message = new Message(topic, "Hello ForgeMQ ACK");
        message.setPartition(partition);
        message.setPartitionOffset(0L);

        message = messageRepository.saveAndFlush(message);
    }

    private ConsumerMessageAttempt createProcessingAttempt() {

        ConsumerMessageAttempt attempt =
                new ConsumerMessageAttempt(
                        consumer, consumerGroup, message);

        attempt.setStatus(ProcessingStatus.PROCESSING);
        attempt.setAssignmentGeneration(consumerGroup.getGeneration());
        attempt.setLeaseUntil(LocalDateTime.now().plusSeconds(30));

        return attemptRepository.saveAndFlush(attempt);
    }

    private AckRequestDTO createAckRequest() {

        AckRequestDTO request = new AckRequestDTO();

        request.setMessageId(message.getId());
        request.setGeneration(consumerGroup.getGeneration());

        return request;
    }

    @Test
    void shouldAcknowledgeMessageAndAdvanceCommittedOffset() {

        ConsumerMessageAttempt attempt = createProcessingAttempt();

        AckRequestDTO request = createAckRequest();

        consumerService.acknowledgeMessages(
                consumer.getId(), request);

        ConsumerMessageAttempt updatedAttempt =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        ConsumerGroupPartitionOffset updatedOffset =
                offsetRepository.findByConsumerGroupAndPartition(
                        consumerGroup, partition).orElseThrow();

        assertThat(updatedAttempt.getStatus())
                .isEqualTo(ProcessingStatus.ACKED);

        assertThat(updatedAttempt.getLeaseUntil()).isNull();

        assertThat(updatedOffset.getCommittedOffset())
                .isEqualTo(0L);
    }

    @Test
    void shouldHandleDuplicateAcknowledgementIdempotently() {

        ConsumerMessageAttempt attempt = createProcessingAttempt();

        AckRequestDTO request = createAckRequest();

        // First ACK
        consumerService.acknowledgeMessages(
                consumer.getId(), request);

        // Second ACK for the same message
        consumerService.acknowledgeMessages(
                consumer.getId(), request);

        ConsumerMessageAttempt updatedAttempt =
                attemptRepository.findById(attempt.getId())
                        .orElseThrow();

        ConsumerGroupPartitionOffset updatedOffset =
                offsetRepository.findByConsumerGroupAndPartition(
                        consumerGroup, partition).orElseThrow();

        assertThat(updatedAttempt.getStatus())
                .isEqualTo(ProcessingStatus.ACKED);

        assertThat(updatedOffset.getCommittedOffset())
                .isEqualTo(0L);
    }

    @Test
    void shouldRejectAcknowledgementWhenAttemptDoesNotExist() {

        AckRequestDTO request = createAckRequest();

        assertThrows(RuntimeException.class,
                () -> consumerService.acknowledgeMessages(
                        consumer.getId(), request));
    }

    @Test
    void shouldRejectAcknowledgementWithStaleGeneration() {

        createProcessingAttempt();

        AckRequestDTO request = createAckRequest();

        request.setGeneration(
                consumerGroup.getGeneration() - 1);

        assertThrows(RuntimeException.class,
                () -> consumerService.acknowledgeMessages(
                        consumer.getId(), request));

        ConsumerMessageAttempt attempt =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                consumerGroup.getId(), message.getId())
                        .orElseThrow();

        assertThat(attempt.getStatus())
                .isEqualTo(ProcessingStatus.PROCESSING);
    }
}

