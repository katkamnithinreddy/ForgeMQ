package com.forgeMQ.forgeMQ.Integration;

import com.forgeMQ.forgeMQ.Entity.*;
import com.forgeMQ.forgeMQ.Repository.*;
import com.forgeMQ.forgeMQ.Service.ConsumerService;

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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerFetchingIntegrationTest {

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
    private ConsumerGroupRepository consumerGroupRepository;

    @Autowired
    private ConsumerGroupTopicRepository consumerGroupTopicRepository;

    @Autowired
    private ConsumerRepository consumerRepository;

    @Autowired
    private ConsumerPartitionAssignmentRepository assignmentRepository;

    @Autowired
    private MessageRepository messageRepository;

    @Autowired
    private ConsumerMessageAttemptRepository attemptRepository;

    private Topic topic;
    private Partition partition;
    private ConsumerGroup group;
    private Consumer consumer;
    private Message message;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("fetch-topic"));

        group = consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("fetch-group"));

        consumerGroupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(group, topic));

        partition = createPartition(0);

        consumer = createConsumer("consumer-1", group);

        createAssignment(consumer, partition, group.getGeneration());

        message = createMessage(partition, "First message");
    }

    private Partition createPartition(int number) {
        Partition p = new Partition(topic, number);
        p.setPartitionOffset(0L);
        return partitionRepository.saveAndFlush(p);
    }

    private Consumer createConsumer(String name, ConsumerGroup consumerGroup) {
        Consumer c = new Consumer(name, topic);
        c.setConsumerGroup(consumerGroup);
        return consumerRepository.saveAndFlush(c);
    }

    private void createAssignment(
            Consumer c, Partition p, Long generation) {

        ConsumerPartitionAssignment assignment =
                new ConsumerPartitionAssignment(c, group, p);

        assignment.setGeneration(generation);

        assignmentRepository.saveAndFlush(assignment);
    }

    private Message createMessage(Partition p, String payload) {

        Message m = new Message(topic, payload);
        m.setPartition(p);
        m.setPartitionOffset(0L);

        return messageRepository.saveAndFlush(m);
    }

    @Test
    void shouldDeliverMessageAndCreateProcessingAttempt() {

        List<Message> messages =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(messages).hasSize(1);
        assertThat(messages.get(0).getId()).isEqualTo(message.getId());

        ConsumerMessageAttempt attempt =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                group.getId(), message.getId())
                        .orElseThrow();

        assertThat(attempt.getStatus())
                .isEqualTo(ProcessingStatus.PROCESSING);

        assertThat(attempt.getLeaseUntil()).isNotNull();

        assertThat(attempt.getAssignmentGeneration())
                .isEqualTo(group.getGeneration());
    }

    @Test
    void shouldFetchOnlyMessagesFromAssignedPartition() {

        Partition secondPartition = createPartition(1);

        Consumer secondConsumer =
                createConsumer("consumer-2", group);

        createAssignment(
                secondConsumer,
                secondPartition,
                group.getGeneration());

        Message secondMessage =
                createMessage(secondPartition, "Second partition message");

        List<Message> messages =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(messages).hasSize(1);

        assertThat(messages.get(0).getPartition().getId())
                .isEqualTo(partition.getId());

        assertThat(messages)
                .extracting(Message::getId)
                .doesNotContain(secondMessage.getId());
    }

    @Test
    void shouldIgnoreStalePartitionAssignment() {

        ConsumerPartitionAssignment assignment =
                assignmentRepository
                        .findByConsumerIdAndPartitionId(
                                consumer.getId(), partition.getId())
                        .orElseThrow();

        assignment.setGeneration(group.getGeneration() - 1);

        assignmentRepository.saveAndFlush(assignment);

        List<Message> messages =
                consumerService.getMessagesForConsumer(consumer.getId());

        assertThat(messages).isEmpty();

        assertThat(
                attemptRepository.findByConsumerGroupIdAndMessageId(
                        group.getId(), message.getId())
        ).isEmpty();
    }

    @Test
    void shouldRejectInactiveConsumer() {

        consumer.setStatus(ConsumerStatus.INACTIVE);

        consumerRepository.saveAndFlush(consumer);

        assertThatThrownBy(() ->
                consumerService.getMessagesForConsumer(consumer.getId()))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Inactive consumer");
    }
}