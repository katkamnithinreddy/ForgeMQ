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

import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class ConcurrentMessagePublishingIntegrationTest {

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

    @BeforeEach
    void setUp() {

        topicName = "concurrency-topic-" + UUID.randomUUID();

        Topic topic = topicRepository.saveAndFlush(
                new Topic(topicName));

        Partition partition = new Partition(topic, 0);
        partition.setPartitionOffset(0L);

        partitionRepository.saveAndFlush(partition);
    }

    @Test
    void shouldAssignUniqueOffsetsWhenMultipleProducersPublishSimultaneously()
            throws Exception {

        int threadCount = 10;

        ExecutorService executor =
                Executors.newFixedThreadPool(threadCount);

        CountDownLatch readyLatch =
                new CountDownLatch(threadCount);

        CountDownLatch startLatch =
                new CountDownLatch(1);

        try {

            List<Future<Message>> futures =
                    new java.util.ArrayList<>();

            // Submit all producer tasks
            for (int i = 0; i < threadCount; i++) {

                final int producerId = i;

                Future<Message> future = executor.submit(() -> {

                    readyLatch.countDown();

                    // Wait until all producers are ready
                    startLatch.await();

                    PublishMessageRequestDTO request =
                            new PublishMessageRequestDTO();

                    request.setPayload(
                            "Message from producer " + producerId);

                    request.setMessageKey(null);

                    return messageService.publishMessage(
                            topicName, request);
                });

                futures.add(future);
            }

            // Wait until all threads are ready
            assertThat(readyLatch.await(15, TimeUnit.SECONDS))
                    .isTrue();

            // Release all producers simultaneously
            startLatch.countDown();

            // Wait for all publishing operations
            for (Future<Message> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }

            // Fetch all published messages
            Topic topic =
                    topicRepository.findByName(topicName)
                            .orElseThrow();

            List<Message> messages =
                    messageRepository.findAllByTopic(topic);

            assertThat(messages).hasSize(threadCount);

            // Extract partition offsets
            List<Long> actualOffsets = messages.stream()
                    .map(Message::getPartitionOffset)
                    .sorted()
                    .toList();

            // Expected offsets: 0,1,2,3,4,5,6,7,8,9
            List<Long> expectedOffsets =
                    LongStream.range(0, threadCount)
                            .boxed()
                            .toList();

            assertThat(actualOffsets)
                    .containsExactlyElementsOf(expectedOffsets);

            // Verify all messages belong to the same partition
            assertThat(messages)
                    .extracting(m -> m.getPartition().getPartitionNumber())
                    .containsOnly(0);

        } finally {

            executor.shutdownNow();

            assertThat(executor.awaitTermination(
                    10, TimeUnit.SECONDS)).isTrue();
        }
    }
}
