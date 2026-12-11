package com.forgeMQ.forgeMQ.Integration;

import static org.assertj.core.api.Assertions.assertThat;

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
import com.forgeMQ.forgeMQ.Service.ConsumerRebalanceService;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerRebalanceIntegrationTest {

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
    private ConsumerRebalanceService rebalanceService;

    @Autowired
    private TopicRepository topicRepository;

    @Autowired
    private ConsumerGroupRepository groupRepository;

    @Autowired
    private ConsumerGroupTopicRepository groupTopicRepository;

    @Autowired
    private ConsumerRepository consumerRepository;

    @Autowired
    private PartitionRepository partitionRepository;

    @Autowired
    private ConsumerPartitionAssignmentRepository assignmentRepository;

    private Topic topic;
    private ConsumerGroup group;
    private Consumer consumerA;
    private Consumer consumerB;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("rebalance-test-topic"));

        group = groupRepository.saveAndFlush(
                new ConsumerGroup("rebalance-test-group"));

        groupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(group, topic));

        // Create four partitions
        for (int i = 0; i < 4; i++) {
            Partition partition = new Partition(topic, i);
            partition.setPartitionOffset(0L);
            partitionRepository.saveAndFlush(partition);
        }

        consumerA = createConsumer("consumer-A");
        consumerB = createConsumer("consumer-B");
    }

    private Consumer createConsumer(String name) {

        Consumer consumer = new Consumer(name, topic);
        consumer.setConsumerGroup(group);
        consumer.setStatus(ConsumerStatus.ACTIVE);

        return consumerRepository.saveAndFlush(consumer);
    }

    @Test
    void shouldDistributePartitionsAmongActiveConsumers() {

        rebalanceService.rebalance(group.getId());

        List<ConsumerPartitionAssignment> assignmentsA =
                assignmentRepository.findByConsumerId(consumerA.getId());

        List<ConsumerPartitionAssignment> assignmentsB =
                assignmentRepository.findByConsumerId(consumerB.getId());

        assertThat(assignmentsA).hasSize(2);
        assertThat(assignmentsB).hasSize(2);

        assertThat(groupRepository.findById(group.getId())
                .orElseThrow().getGeneration()).isEqualTo(1L);
    }

    @Test
    void shouldIncrementGenerationAfterRebalancing() {

        rebalanceService.rebalance(group.getId());

        ConsumerGroup updatedGroup =
                groupRepository.findById(group.getId()).orElseThrow();

        assertThat(updatedGroup.getGeneration()).isEqualTo(1L);

        rebalanceService.rebalance(group.getId());

        updatedGroup =
                groupRepository.findById(group.getId()).orElseThrow();

        assertThat(updatedGroup.getGeneration()).isEqualTo(2L);
    }

    @Test
    void shouldRedistributePartitionsWhenNewConsumerJoins() {

        // Initial assignment among two consumers
        rebalanceService.rebalance(group.getId());

        Consumer consumerC = createConsumer("consumer-C");

        // Rebalance after third consumer joins
        rebalanceService.rebalance(group.getId());

        List<ConsumerPartitionAssignment> assignmentsA =
                assignmentRepository.findByConsumerId(consumerA.getId());

        List<ConsumerPartitionAssignment> assignmentsB =
                assignmentRepository.findByConsumerId(consumerB.getId());

        List<ConsumerPartitionAssignment> assignmentsC =
                assignmentRepository.findByConsumerId(consumerC.getId());

        assertThat(assignmentsA).hasSize(2);
        assertThat(assignmentsB).hasSize(1);
        assertThat(assignmentsC).hasSize(1);

        assertThat(assignmentRepository.findAll()).hasSize(4);

        ConsumerGroup updatedGroup =
                groupRepository.findById(group.getId()).orElseThrow();

        assertThat(updatedGroup.getGeneration()).isEqualTo(2L);

        assertThat(assignmentRepository.findAll())
                .allMatch(a -> a.getGeneration()
                        .equals(updatedGroup.getGeneration()));
    }

    @Test
    void shouldDeleteAssignmentsWhenNoActiveConsumersExist() {

        // Create initial assignments
        rebalanceService.rebalance(group.getId());

        // Make all consumers inactive
        consumerA.setStatus(ConsumerStatus.INACTIVE);
        consumerB.setStatus(ConsumerStatus.INACTIVE);

        consumerRepository.saveAllAndFlush(
                List.of(consumerA, consumerB));

        // Rebalance with no active consumers
        rebalanceService.rebalance(group.getId());

        assertThat(assignmentRepository.findAll()).isEmpty();

        ConsumerGroup updatedGroup =
                groupRepository.findById(group.getId()).orElseThrow();

        assertThat(updatedGroup.getGeneration()).isEqualTo(2L);
        assertThat(updatedGroup.getStatus())
                .isEqualTo(ConsumerGroupStatus.STABLE);
    }
}
