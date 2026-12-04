package com.forgeMQ.forgeMQ.Integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.LocalDateTime;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;

import com.forgeMQ.forgeMQ.Entity.*;
import com.forgeMQ.forgeMQ.Repository.*;
import com.forgeMQ.forgeMQ.Service.ConsumerService;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerServiceIntegrationTest {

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

        // 1. Create topic
        topic = topicRepository.saveAndFlush(
                new Topic("consumer-service-test-topic"));

        // 2. Create consumer group
        consumerGroup = consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("consumer-service-test-group"));

        // 3. Subscribe consumer group to topic
        consumerGroupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(consumerGroup, topic));

        // 4. Create partition
        partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);
        partition = partitionRepository.saveAndFlush(partition);

        // 5. Create consumer
        consumer = new Consumer("consumer-A", topic);
        consumer.setConsumerGroup(consumerGroup);
        consumer.setStatus(ConsumerStatus.ACTIVE);
        consumer.setLastHeartbeat(LocalDateTime.now());
        consumer = consumerRepository.saveAndFlush(consumer);

        // 6. Create partition assignment
        ConsumerPartitionAssignment assignment =
                new ConsumerPartitionAssignment(
                        consumer, consumerGroup, partition);

        assignment.setGeneration(consumerGroup.getGeneration());

        assignmentRepository.saveAndFlush(assignment);

        // 7. Create initial group-partition offset
        ConsumerGroupPartitionOffset groupOffset =
                new ConsumerGroupPartitionOffset();

        groupOffset.setConsumerGroup(consumerGroup);
        groupOffset.setPartition(partition);
        groupOffset.setCommittedOffset(-1L);
        groupOffset.setLastUpdated(LocalDateTime.now());

        offsetRepository.saveAndFlush(groupOffset);

        // 8. Create message at partition offset 0
        message = new Message(topic, "Hello ForgeMQ");
        message.setPartition(partition);
        message.setPartitionOffset(0L);

        message = messageRepository.saveAndFlush(message);
    }

    @Test
    void shouldStartSpringApplicationContext() {
        assertThat(consumerService).isNotNull();
    }

    @Test
    void shouldDeliverMessageAndCreateProcessingAttempt() {

        List<Message> messages =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(messages).hasSize(1);
        assertThat(messages.get(0).getPayload())
                .isEqualTo("Hello ForgeMQ");

        ConsumerMessageAttempt attempt =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                consumerGroup.getId(), message.getId())
                        .orElseThrow();

        assertThat(attempt.getStatus())
                .isEqualTo(ProcessingStatus.PROCESSING);

        assertThat(attempt.getConsumer().getId())
                .isEqualTo(consumer.getId());

        assertThat(attempt.getAssignmentGeneration())
                .isEqualTo(consumerGroup.getGeneration());

        assertThat(attempt.getLeaseUntil()).isAfter(LocalDateTime.now());
    }

    @Test
    void shouldNotRedeliverMessageWhileLeaseIsValid() {

        List<Message> firstFetch =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(firstFetch).hasSize(1);

        List<Message> secondFetch =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(secondFetch).isEmpty();

        assertThat(attemptRepository.findAll()).hasSize(1);
    }

    @Test
    void shouldRedeliverMessageAfterLeaseExpires() {

        List<Message> firstFetch =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(firstFetch).hasSize(1);

        ConsumerMessageAttempt attempt =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                consumerGroup.getId(), message.getId())
                        .orElseThrow();

        // Simulate an expired lease
        attempt.setLeaseUntil(LocalDateTime.now().minusSeconds(10));

        attemptRepository.saveAndFlush(attempt);

        List<Message> secondFetch =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(secondFetch).hasSize(1);

        ConsumerMessageAttempt updatedAttempt =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                consumerGroup.getId(), message.getId())
                        .orElseThrow();

        assertThat(updatedAttempt.getLeaseUntil())
                .isAfter(LocalDateTime.now());
    }

    @Test
    void shouldRejectInactiveConsumer() {

        consumer.setStatus(ConsumerStatus.INACTIVE);
        consumerRepository.saveAndFlush(consumer);

        assertThrows(RuntimeException.class,
                () -> consumerService.getMessagesForConsumer(
                        consumer.getId()));
    }
}
