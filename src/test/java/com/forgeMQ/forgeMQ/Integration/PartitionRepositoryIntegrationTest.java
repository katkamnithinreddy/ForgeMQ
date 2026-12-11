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

import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;

@SpringBootTest
@Testcontainers
@Transactional
class PartitionRepositoryIntegrationTest {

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
    private PartitionRepository partitionRepository;

    @Autowired
    private TopicRepository topicRepository;

    private Topic topic;

    @BeforeEach
    void setUp() {

        topic = topicRepository.saveAndFlush(
                new Topic("partition-integration-topic")
        );
    }

    @Test
    void shouldStartSpringApplicationContext() {

        assertThat(partitionRepository).isNotNull();
        assertThat(topicRepository).isNotNull();
    }

    @Test
    void shouldSaveAndRetrievePartition() {

        Partition partition = new Partition();

        partition.setTopic(topic);
        partition.setPartitionNumber(0);
        partition.setPartitionOffset(0L);

        Partition savedPartition =
                partitionRepository.saveAndFlush(partition);

        Partition retrievedPartition =
                partitionRepository.findById(savedPartition.getId())
                        .orElseThrow();

        assertThat(retrievedPartition.getId()).isNotNull();
        assertThat(retrievedPartition.getTopic().getId())
                .isEqualTo(topic.getId());
        assertThat(retrievedPartition.getPartitionNumber()).isEqualTo(0);
        assertThat(retrievedPartition.getPartitionOffset()).isEqualTo(0L);
    }

    @Test
    void shouldFindPartitionsByTopicId() {

        Partition first = new Partition();
        first.setTopic(topic);
        first.setPartitionNumber(0);
        first.setPartitionOffset(0L);

        Partition second = new Partition();
        second.setTopic(topic);
        second.setPartitionNumber(1);
        second.setPartitionOffset(0L);

        partitionRepository.saveAndFlush(first);
        partitionRepository.saveAndFlush(second);

        List<Partition> partitions =
                partitionRepository.findByTopicId(topic.getId());

        assertThat(partitions).hasSize(2);
    }

    @Test
    void shouldFindPartitionByTopicIdAndPartitionNumber() {

        Partition partition = new Partition();

        partition.setTopic(topic);
        partition.setPartitionNumber(0);
        partition.setPartitionOffset(0L);

        partitionRepository.saveAndFlush(partition);

        Partition retrievedPartition =
                partitionRepository
                        .findByTopicIdAndPartitionNumber(topic.getId(), 0)
                        .get(0);

        assertThat(retrievedPartition.getPartitionNumber()).isEqualTo(0);
        assertThat(retrievedPartition.getTopic().getId())
                .isEqualTo(topic.getId());
    }

    @Test
    void shouldRejectDuplicatePartitionNumberForSameTopic() {

        Partition first = new Partition();

        first.setTopic(topic);
        first.setPartitionNumber(0);
        first.setPartitionOffset(0L);

        partitionRepository.saveAndFlush(first);

        Partition duplicate = new Partition();

        duplicate.setTopic(topic);
        duplicate.setPartitionNumber(0);
        duplicate.setPartitionOffset(0L);

        assertThrows(
                DataIntegrityViolationException.class,
                () -> partitionRepository.saveAndFlush(duplicate)
        );
    }

    @Test
    void shouldInitializePartitionOffsetToZero() {

        Partition partition = new Partition();

        partition.setTopic(topic);
        partition.setPartitionNumber(0);
        partition.setPartitionOffset(0L);

        Partition savedPartition =
                partitionRepository.saveAndFlush(partition);

        assertThat(savedPartition.getPartitionOffset()).isZero();
    }
}