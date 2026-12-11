package com.forgeMQ.forgeMQ.Integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDateTime;
import java.util.List;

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

import com.forgeMQ.forgeMQ.Entity.Consumer;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerStatus;
import com.forgeMQ.forgeMQ.Entity.Topic;

import com.forgeMQ.forgeMQ.Repository.ConsumerRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerRepositoryIntegrationTest {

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
    private ConsumerRepository consumerRepository;

    @Autowired
    private TopicRepository topicRepository;

    @Autowired
    private ConsumerGroupRepository consumerGroupRepository;

    private Topic topic;
    private ConsumerGroup consumerGroup;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("consumer-integration-topic"));

        consumerGroup = consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("integration-group"));
    }

    private Consumer createConsumer(String name) {

        Consumer consumer = new Consumer(name, topic);
        consumer.setConsumerGroup(consumerGroup);
        consumer.setLastHeartbeat(LocalDateTime.now());

        return consumerRepository.saveAndFlush(consumer);
    }

    @Test
    void shouldStartSpringApplicationContext() {

        assertThat(consumerRepository).isNotNull();
        assertThat(topicRepository).isNotNull();
        assertThat(consumerGroupRepository).isNotNull();
    }

    @Test
    void shouldSaveAndRetrieveConsumer() {

        Consumer savedConsumer = createConsumer("consumer-1");

        Consumer retrievedConsumer =
                consumerRepository.findById(savedConsumer.getId())
                        .orElseThrow();

        assertThat(retrievedConsumer.getName()).isEqualTo("consumer-1");
        assertThat(retrievedConsumer.getTopic().getId())
                .isEqualTo(topic.getId());
        assertThat(retrievedConsumer.getConsumerGroup().getId())
                .isEqualTo(consumerGroup.getId());
        assertThat(retrievedConsumer.getStatus())
                .isEqualTo(ConsumerStatus.ACTIVE);
    }

    @Test
    void shouldCheckConsumerExistsByName() {

        createConsumer("consumer-1");

        assertThat(consumerRepository.existsByName("consumer-1")).isTrue();

        assertThat(consumerRepository.existsByName("unknown-consumer"))
                .isFalse();
    }

    @Test
    void shouldFindConsumersByTopicName() {

        createConsumer("consumer-1");
        createConsumer("consumer-2");

        List<Consumer> consumers =
                consumerRepository.findByTopicName(topic.getName());

        assertThat(consumers).hasSize(2);
    }

    @Test
    void shouldFindConsumersByStatus() {

        Consumer activeConsumer = createConsumer("active-consumer");

        Consumer inactiveConsumer = createConsumer("inactive-consumer");
        inactiveConsumer.setStatus(ConsumerStatus.INACTIVE);

        consumerRepository.saveAndFlush(inactiveConsumer);

        List<Consumer> activeConsumers =
                consumerRepository.findByStatus(ConsumerStatus.ACTIVE);

        assertThat(activeConsumers)
                .extracting(Consumer::getName)
                .contains(activeConsumer.getName())
                .doesNotContain(inactiveConsumer.getName());
    }

    @Test
    void shouldFindConsumersByGroupAndStatus() {

        createConsumer("consumer-1");
        createConsumer("consumer-2");

        List<Consumer> consumers =
                consumerRepository.findByConsumerGroupAndStatus(
                        consumerGroup,
                        ConsumerStatus.ACTIVE
                );

        assertThat(consumers).hasSize(2);
    }

    @Test
    void shouldFindConsumersWithOldHeartbeat() {

        Consumer consumer = createConsumer("old-heartbeat-consumer");

        consumer.setLastHeartbeat(
                LocalDateTime.now().minusMinutes(2));

        consumerRepository.saveAndFlush(consumer);

        List<Consumer> inactiveConsumers =
                consumerRepository.findByStatusAndLastHeartbeatBefore(
                        ConsumerStatus.ACTIVE,
                        LocalDateTime.now().minusMinutes(1)
                );

        assertThat(inactiveConsumers)
                .extracting(Consumer::getName)
                .contains("old-heartbeat-consumer");
    }

    @Test
    void shouldUpdateConsumerStatus() {

        Consumer consumer = createConsumer("consumer-1");

        consumer.setStatus(ConsumerStatus.INACTIVE);

        consumerRepository.flush();

        Consumer updatedConsumer =
                consumerRepository.findById(consumer.getId())
                        .orElseThrow();

        assertThat(updatedConsumer.getStatus())
                .isEqualTo(ConsumerStatus.INACTIVE);
    }

    @Test
    void shouldDeleteConsumer() {

        Consumer consumer = createConsumer("consumer-1");

        Long consumerId = consumer.getId();

        consumerRepository.deleteById(consumerId);
        consumerRepository.flush();

        assertThat(consumerRepository.findById(consumerId)).isEmpty();
    }
}