package com.forgeMQ.forgeMQ.Integration;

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
import org.springframework.transaction.annotation.Transactional;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerGroupIsolationIntegrationTest {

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

    private Topic topic;
    private Partition partition;
    private Message message;

    private ConsumerGroup groupA;
    private ConsumerGroup groupB;

    private Consumer consumerA;
    private Consumer consumerB;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("orders"));

        partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);

        partition = partitionRepository.saveAndFlush(partition);

        message = new Message(topic, "Order created");
        message.setPartition(partition);
        message.setPartitionOffset(0L);

        message = messageRepository.saveAndFlush(message);

        // Create two independent consumer groups
        groupA = groupRepository.saveAndFlush(
                new ConsumerGroup("group-A"));

        groupB = groupRepository.saveAndFlush(
                new ConsumerGroup("group-B"));

        // Both groups subscribe to the same topic
        groupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(groupA, topic));

        groupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(groupB, topic));

        // Create consumers
        consumerA = createConsumer("consumer-A", groupA);
        consumerB = createConsumer("consumer-B", groupB);

        // Both groups can own an assignment for the same partition
        createAssignment(consumerA, groupA);
        createAssignment(consumerB, groupB);
    }

    private Consumer createConsumer(String name, ConsumerGroup group) {

        Consumer consumer = new Consumer(name, topic);
        consumer.setConsumerGroup(group);

        return consumerRepository.saveAndFlush(consumer);
    }

    private void createAssignment(
            Consumer consumer, ConsumerGroup group) {

        ConsumerPartitionAssignment assignment =
                new ConsumerPartitionAssignment(
                        consumer, group, partition);

        assignment.setGeneration(group.getGeneration());

        assignmentRepository.saveAndFlush(assignment);
    }

    private void fetchMessagesForBothGroups() {

        List<Message> messagesA =
                consumerService.getMessagesForConsumer(consumerA.getId());

        List<Message> messagesB =
                consumerService.getMessagesForConsumer(consumerB.getId());

        assertThat(messagesA).hasSize(1);
        assertThat(messagesB).hasSize(1);

        assertThat(messagesA.get(0).getId())
                .isEqualTo(messagesB.get(0).getId());
    }

    @Test
    void shouldAllowBothGroupsToConsumeSameMessage() {

        fetchMessagesForBothGroups();

        ConsumerMessageAttempt attemptA =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                groupA.getId(), message.getId())
                        .orElseThrow();

        ConsumerMessageAttempt attemptB =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                groupB.getId(), message.getId())
                        .orElseThrow();

        assertThat(attemptA.getStatus())
                .isEqualTo(ProcessingStatus.PROCESSING);

        assertThat(attemptB.getStatus())
                .isEqualTo(ProcessingStatus.PROCESSING);

        assertThat(attemptA.getId())
                .isNotEqualTo(attemptB.getId());
    }

    @Test
    void shouldAdvanceOnlyAcknowledgingGroupOffset() {

        fetchMessagesForBothGroups();

        AckRequestDTO request = new AckRequestDTO();
        request.setMessageId(message.getId());
        request.setGeneration(groupA.getGeneration());

        consumerService.acknowledgeMessages(
                consumerA.getId(), request);

        ConsumerGroupPartitionOffset offsetA =
                offsetRepository
                        .findByConsumerGroupAndPartition(
                                groupA, partition)
                        .orElseThrow();

        ConsumerGroupPartitionOffset offsetB =
                offsetRepository
                        .findByConsumerGroupAndPartition(
                                groupB, partition)
                        .orElseThrow();

        assertThat(offsetA.getCommittedOffset()).isEqualTo(0L);

        assertThat(offsetB.getCommittedOffset()).isEqualTo(-1L);
    }

    @Test
    void shouldMaintainIndependentProcessingAttempts() {

        fetchMessagesForBothGroups();

        AckRequestDTO request = new AckRequestDTO();
        request.setMessageId(message.getId());
        request.setGeneration(groupA.getGeneration());

        consumerService.acknowledgeMessages(
                consumerA.getId(), request);

        ConsumerMessageAttempt attemptA =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                groupA.getId(), message.getId())
                        .orElseThrow();

        ConsumerMessageAttempt attemptB =
                attemptRepository
                        .findByConsumerGroupIdAndMessageId(
                                groupB.getId(), message.getId())
                        .orElseThrow();

        assertThat(attemptA.getStatus())
                .isEqualTo(ProcessingStatus.ACKED);

        assertThat(attemptB.getStatus())
                .isEqualTo(ProcessingStatus.PROCESSING);
    }
}