package com.forgeMQ.forgeMQ.Concurrency;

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

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class ConcurrentPublishingDifferentPartitionsIntegrationTest {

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

    private String topicName;

    private final Map<Integer, String> partitionKeys = new HashMap<>();

    @BeforeEach
    void setUp() {

        topicName = "multi-partition-topic-" + UUID.randomUUID();

        Topic topic = topicRepository.saveAndFlush(
                new Topic(topicName));

        for (int i = 0; i < 3; i++) {

            Partition partition = new Partition(topic, i);
            partition.setPartitionOffset(0L);

            partitionRepository.saveAndFlush(partition);
        }

        // Generate keys that map to each partition.
        for (int target = 0; target < 3; target++) {

            String key = null;

            for (int candidate = 0; candidate < 10000; candidate++) {

                String possibleKey = "key-" + candidate;

                int selected = Math.floorMod(
                        possibleKey.hashCode(), 3);

                if (selected == target) {
                    key = possibleKey;
                    break;
                }
            }

            if (key == null) {
                throw new IllegalStateException(
                        "Could not generate key for partition " + target);
            }

            partitionKeys.put(target, key);
        }
    }

    @Test
    void shouldPublishMessagesConcurrentlyToDifferentPartitions()
            throws Exception {

        int messagesPerPartition = 5;
        int partitionCount = 3;

        ExecutorService executor =
                Executors.newFixedThreadPool(partitionCount);

        CountDownLatch readyLatch =
                new CountDownLatch(partitionCount);

        CountDownLatch startLatch =
                new CountDownLatch(1);

        try {

            List<Future<List<Message>>> futures =
                    new ArrayList<>();

            for (int partitionNumber = 0;
                    partitionNumber < partitionCount;
                    partitionNumber++) {

                final int targetPartition = partitionNumber;

                Future<List<Message>> future =
                        executor.submit(() -> {

                            readyLatch.countDown();
                            startLatch.await();

                            List<Message> published =
                                    new ArrayList<>();

                            for (int i = 0;
                                    i < messagesPerPartition;
                                    i++) {

                                PublishMessageRequestDTO request =
                                        new PublishMessageRequestDTO();

                                request.setPayload(
                                        "Partition " + targetPartition
                                                + " message " + i);

                                request.setMessageKey(
                                        partitionKeys.get(targetPartition));

                                Message message =
                                        messageService.publishMessage(
                                                topicName, request);

                                published.add(message);
                            }

                            return published;
                        });

                futures.add(future);
            }

            assertThat(readyLatch.await(15, TimeUnit.SECONDS))
                    .isTrue();

            startLatch.countDown();

            for (Future<List<Message>> future : futures) {
                future.get(45, TimeUnit.SECONDS);
            }

            Topic topic = topicRepository.findByName(topicName)
                    .orElseThrow();

            List<Message> allMessages =
                    messageRepository.findAllByTopic(topic);

            assertThat(allMessages)
                    .hasSize(partitionCount * messagesPerPartition);

            // Verify each partition independently.
            for (int partitionNumber = 0;
                    partitionNumber < partitionCount;
                    partitionNumber++) {

                final int expectedPartition = partitionNumber;

                List<Message> partitionMessages =
                        allMessages.stream()
                                .filter(m ->
                                        m.getPartition()
                                                .getPartitionNumber()
                                                .equals(expectedPartition))
                                .toList();

                assertThat(partitionMessages)
                        .hasSize(messagesPerPartition);

                List<Long> offsets =
                        partitionMessages.stream()
                                .map(Message::getPartitionOffset)
                                .sorted()
                                .toList();

                List<Long> expectedOffsets =
                        LongStream.range(0, messagesPerPartition)
                                .boxed()
                                .toList();

                assertThat(offsets)
                        .containsExactlyElementsOf(expectedOffsets);
            }

        } finally {

            executor.shutdownNow();

            assertThat(executor.awaitTermination(
                    10, TimeUnit.SECONDS)).isTrue();
        }
    }
}