package com.forgeMQ.forgeMQ.Integration;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.forgeMQ.forgeMQ.Entity.Message;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.MessageRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;

@SpringBootTest
@Testcontainers
@Transactional
class MessageRepositoryIntegrationTest {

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
    private MessageRepository messageRepository;

    @Autowired
    private TopicRepository topicRepository;

    private Topic topic;

    @BeforeEach
    void setUp() {
        topic = topicRepository.save(new Topic("integration-test-topic"));
    }

    @Test
    void shouldStartSpringApplicationContext() {
        assertThat(messageRepository).isNotNull();
        assertThat(topicRepository).isNotNull();
    }

    @Test
    void shouldSaveAndRetrieveMessage() {

        Message message = new Message(topic, "Hello ForgeMQ");

        message.setPartitionOffset(0L);

        Message savedMessage = messageRepository.saveAndFlush(message);

        Message retrievedMessage =
                messageRepository.findById(savedMessage.getId()).orElseThrow();

        assertThat(retrievedMessage.getPayload())
                .isEqualTo("Hello ForgeMQ");

        assertThat(retrievedMessage.getTopic().getId())
                .isEqualTo(topic.getId());

        assertThat(retrievedMessage.getId()).isNotNull();
    }

    @Test
    void shouldFindAllMessagesByTopic() {

        Message first = new Message(topic, "Message 1");
        first.setPartitionOffset(0L);

        Message second = new Message(topic, "Message 2");
        second.setPartitionOffset(1L);

        messageRepository.saveAndFlush(first);
        messageRepository.saveAndFlush(second);

        List<Message> messages = messageRepository.findAllByTopic(topic);

        assertThat(messages).hasSize(2);
    }

    @Test
    void shouldRejectDuplicatePayloadForSameTopic() {

        Message first = new Message(topic, "Duplicate payload");
        first.setPartitionOffset(0L);

        messageRepository.saveAndFlush(first);

        Message duplicate = new Message(topic, "Duplicate payload");
        duplicate.setPartitionOffset(1L);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> messageRepository.saveAndFlush(duplicate)
        );
    }
}