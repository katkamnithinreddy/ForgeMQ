package com.forgeMQ.forgeMQ.Integration;

import com.forgeMQ.forgeMQ.DTOs.PublishMessageRequestDTO;
import com.forgeMQ.forgeMQ.Entity.Message;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.MessageRepository;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;
import com.forgeMQ.forgeMQ.Service.MessageService;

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


import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Testcontainers
@Transactional
class MessagePublishingIntegrationTest {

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
    private MessageService messageService;

    @Autowired
    private TopicRepository topicRepository;

    @Autowired
    private PartitionRepository partitionRepository;

    @Autowired
    private MessageRepository messageRepository;

    private Topic topic;

    @BeforeEach 
    void setUp() {
        topic = topicRepository.saveAndFlush(new Topic("test-topic"));

        createPartition(0);
        createPartition(1);
        createPartition(2);
    }

    private Partition createPartition(int partitionNumber) {
        Partition partition = new Partition(topic, partitionNumber);
        partition.setPartitionOffset(0L);
        return partitionRepository.saveAndFlush(partition);
    }

    private PublishMessageRequestDTO createRequest(
            String payload, String messageKey) {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload(payload);
        request.setMessageKey(messageKey);
        return request;
    }

    @Test
    void shouldPublishFirstMessageWithOffsetZero() {

        Message message = messageService.publishMessage(
                topic.getName(),
                createRequest("First message", null));

        assertThat(message.getId()).isNotNull();
        assertThat(message.getPartitionOffset()).isZero();
        assertThat(message.getPartition()).isNotNull();

        Message savedMessage =
                messageRepository.findById(message.getId()).orElseThrow();

        assertThat(savedMessage.getPayload()).isEqualTo("First message");
        assertThat(savedMessage.getPartitionOffset()).isZero();
    }

    @Test
    void shouldIncrementOffsetsForMessagesInSamePartition() {

        Message first = messageService.publishMessage(
                topic.getName(),
                createRequest("Message 1", null));

        Message second = messageService.publishMessage(
                topic.getName(),
                createRequest("Message 2", null));

        Message third = messageService.publishMessage(
                "test-topic",
                createRequest("Message 3", null));

        assertThat(first.getPartitionOffset()).isEqualTo(0L);
        assertThat(second.getPartitionOffset()).isEqualTo(1L);
        assertThat(third.getPartitionOffset()).isEqualTo(2L);

        assertThat(first.getPartition().getId())
                .isEqualTo(second.getPartition().getId())
                .isEqualTo(third.getPartition().getId());
    }

    @Test
    void shouldSelectSamePartitionForSameMessageKey() {

        Message first = messageService.publishMessage(
                topic.getName(),
                createRequest("Order created", "ORDER-101"));

        Message second = messageService.publishMessage(
                topic.getName(),
                createRequest("Order updated", "ORDER-101"));

        assertThat(first.getPartition().getId())
                .isEqualTo(second.getPartition().getId());

        assertThat(first.getPartitionOffset()).isEqualTo(0L);
        assertThat(second.getPartitionOffset()).isEqualTo(1L);
    }

    @Test
    void shouldThrowExceptionWhenTopicHasNoPartitions() {

        Topic emptyTopic =
                topicRepository.saveAndFlush(new Topic("empty-topic"));

        assertThatThrownBy(() ->
                messageService.publishMessage(
                        emptyTopic.getName(),
                        createRequest("Test message", null)))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("No partitions found");
    }
}
