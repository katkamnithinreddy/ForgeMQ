package com.forgeMQ.forgeMQ.Concurrency;

import com.forgeMQ.forgeMQ.Entity.*;
import com.forgeMQ.forgeMQ.Repository.*;
import com.forgeMQ.forgeMQ.Service.ConsumerRebalanceService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class ConcurrentConsumerRebalanceIntegrationTest {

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
    private PartitionRepository partitionRepository;

    @Autowired
    private ConsumerGroupRepository groupRepository;

    @Autowired
    private ConsumerGroupTopicRepository groupTopicRepository;

    @Autowired
    private ConsumerRepository consumerRepository;

    @Autowired
    private ConsumerPartitionAssignmentRepository assignmentRepository;

    private ConsumerGroup group;

    private final List<Consumer> consumers = new ArrayList<>();

    private final List<Partition> partitions = new ArrayList<>();

    @BeforeEach
    void setUp() {

        String suffix = UUID.randomUUID().toString();

        Topic topic = topicRepository.saveAndFlush(
                new Topic("rebalance-topic-" + suffix));

        group = groupRepository.saveAndFlush(
                new ConsumerGroup("rebalance-group-" + suffix));

        groupTopicRepository.saveAndFlush(
                new ConsumerGroupTopic(group, topic));

        // Create four partitions
        for (int i = 0; i < 4; i++) {

            Partition partition = new Partition(topic, i);
            partition.setPartitionOffset(0L);

            partitions.add(
                    partitionRepository.saveAndFlush(partition));
        }

        // Create two active consumers
        for (int i = 0; i < 2; i++) {

            Consumer consumer =
                    new Consumer("consumer-" + i + "-" + suffix, topic);

            consumer.setConsumerGroup(group);

            consumers.add(
                    consumerRepository.saveAndFlush(consumer));
        }
    }

    @Test
    void shouldMaintainValidAssignmentsDuringConcurrentRebalancing()
            throws Exception {

        int requestCount = 2;

        Long initialGeneration = group.getGeneration();

        ExecutorService executor =
                Executors.newFixedThreadPool(requestCount);

        CountDownLatch readyLatch =
                new CountDownLatch(requestCount);

        CountDownLatch startLatch =
                new CountDownLatch(1);

        try {

            List<Future<Void>> futures = new ArrayList<>();

            for (int i = 0; i < requestCount; i++) {

                Future<Void> future = executor.submit(() -> {

                    readyLatch.countDown();

                    startLatch.await();

                    rebalanceService.rebalance(group.getId());

                    return null;
                });

                futures.add(future);
            }

            assertThat(readyLatch.await(15, TimeUnit.SECONDS))
                    .isTrue();

            // Start both rebalance requests simultaneously
            startLatch.countDown();

            for (Future<Void> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }

            // Reload group to obtain the latest generation
            ConsumerGroup updatedGroup =
                    groupRepository.findById(group.getId())
                            .orElseThrow();

            // Both rebalance transactions should complete
            assertThat(updatedGroup.getGeneration())
                    .isEqualTo(initialGeneration + requestCount);

            // Get assignments belonging to this group
            List<ConsumerPartitionAssignment> assignments =
                    assignmentRepository.findAll()
                            .stream()
                            .filter(a -> a.getConsumerGroup()
                                    .getId().equals(group.getId()))
                            .toList();

            // Every partition must have exactly one assignment
            assertThat(assignments).hasSize(4);

            assertThat(assignments)
                    .extracting(a -> a.getPartition().getId())
                    .doesNotHaveDuplicates();

            // Every assignment must use the latest generation
            assertThat(assignments)
                    .allSatisfy(assignment ->
                            assertThat(assignment.getGeneration())
                                    .isEqualTo(updatedGroup.getGeneration()));

            // Every assignment must belong to an active consumer
            assertThat(assignments)
                    .allSatisfy(assignment -> {
                        assertThat(assignment.getConsumer().getStatus())
                                .isEqualTo(ConsumerStatus.ACTIVE);

                        assertThat(assignment.getConsumer()
                                .getConsumerGroup().getId())
                                .isEqualTo(group.getId());
                    });

            assertThat(updatedGroup.getStatus())
                    .isEqualTo(ConsumerGroupStatus.STABLE);

        } finally {

            executor.shutdownNow();

            assertThat(executor.awaitTermination(
                    10, TimeUnit.SECONDS)).isTrue();
        }
    }
}
