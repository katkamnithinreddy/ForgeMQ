package com.forgeMQ.forgeMQ.Integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.LocalDateTime;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;

import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupPartitionOffset;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupPartitionOffsetRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerGroupPartitionOffsetRepositoryIntegrationTest {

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
    private ConsumerGroupPartitionOffsetRepository offsetRepository;

    @Autowired
    private ConsumerGroupRepository consumerGroupRepository;

    @Autowired
    private PartitionRepository partitionRepository;

    @Autowired
    private TopicRepository topicRepository;

    private ConsumerGroup consumerGroup;
    private Partition partition;

    @BeforeEach
    void setUp() {

        Topic topic = topicRepository.saveAndFlush(
                new Topic("offset-integration-topic"));

        Partition newpartition = new Partition(topic, 0);
        newpartition.setPartitionOffset(0L);

        partition = partitionRepository.saveAndFlush(newpartition);

        consumerGroup = consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("offset-integration-group"));
    }

    private ConsumerGroupPartitionOffset createOffset(
            ConsumerGroup group,
            Partition partition,
            Long committedOffset) {

        ConsumerGroupPartitionOffset offset =
                new ConsumerGroupPartitionOffset();

        offset.setConsumerGroup(group);
        offset.setPartition(partition);
        offset.setCommittedOffset(committedOffset);
        offset.setLastUpdated(LocalDateTime.now());

        return offset;
    }

    @Test
    void shouldStartSpringApplicationContext() {
        assertThat(offsetRepository).isNotNull();
    }

    @Test
    void shouldSaveAndRetrieveOffset() {

        ConsumerGroupPartitionOffset offset =
                createOffset(consumerGroup, partition, -1L);

        ConsumerGroupPartitionOffset saved =
                offsetRepository.saveAndFlush(offset);

        ConsumerGroupPartitionOffset retrieved =
                offsetRepository.findById(saved.getId()).orElseThrow();

        assertThat(retrieved.getId()).isNotNull();
        assertThat(retrieved.getCommittedOffset()).isEqualTo(-1L);
        assertThat(retrieved.getConsumerGroup().getId())
                .isEqualTo(consumerGroup.getId());
        assertThat(retrieved.getPartition().getId())
                .isEqualTo(partition.getId());
    }

    @Test
    void shouldFindOffsetByConsumerGroupAndPartition() {

        ConsumerGroupPartitionOffset offset =
                createOffset(consumerGroup, partition, 5L);

        offsetRepository.saveAndFlush(offset);

        ConsumerGroupPartitionOffset retrieved =
                offsetRepository.findByConsumerGroupAndPartition(
                        consumerGroup, partition).orElseThrow();

        assertThat(retrieved.getCommittedOffset()).isEqualTo(5L);
    }

    @Test
    void shouldRejectDuplicateConsumerGroupPartitionOffset() {

        ConsumerGroupPartitionOffset first =
                createOffset(consumerGroup, partition, 5L);

        offsetRepository.saveAndFlush(first);

        ConsumerGroupPartitionOffset duplicate =
                createOffset(consumerGroup, partition, 10L);

        assertThrows(DataIntegrityViolationException.class,
                () -> offsetRepository.saveAndFlush(duplicate));
    }

    @Test
    void shouldUpdateCommittedOffset() {

        ConsumerGroupPartitionOffset offset =
                createOffset(consumerGroup, partition, -1L);

        ConsumerGroupPartitionOffset saved =
                offsetRepository.saveAndFlush(offset);

        saved.setCommittedOffset(10L);
        saved.setLastUpdated(LocalDateTime.now());

        offsetRepository.flush();

        ConsumerGroupPartitionOffset updated =
                offsetRepository.findById(saved.getId()).orElseThrow();

        assertThat(updated.getCommittedOffset()).isEqualTo(10L);
    }

    @Test
    void shouldFindOffsetUsingPessimisticWriteQuery() {

        ConsumerGroupPartitionOffset offset =
                createOffset(consumerGroup, partition, 5L);

        offsetRepository.saveAndFlush(offset);

        ConsumerGroupPartitionOffset locked =
                offsetRepository.findForUpdate(
                        consumerGroup, partition).orElseThrow();

        assertThat(locked.getCommittedOffset()).isEqualTo(5L);
    }

    @Test
    void differentConsumerGroupsShouldMaintainSeparateOffsets() {

        ConsumerGroup secondGroup =
                consumerGroupRepository.saveAndFlush(
                        new ConsumerGroup("second-offset-group"));

        ConsumerGroupPartitionOffset firstOffset =
                createOffset(consumerGroup, partition, 5L);

        ConsumerGroupPartitionOffset secondOffset =
                createOffset(secondGroup, partition, 10L);

        offsetRepository.saveAndFlush(firstOffset);
        offsetRepository.saveAndFlush(secondOffset);

        assertThat(offsetRepository.findByConsumerGroupAndPartition(
                consumerGroup, partition).orElseThrow()
                .getCommittedOffset()).isEqualTo(5L);

        assertThat(offsetRepository.findByConsumerGroupAndPartition(
                secondGroup, partition).orElseThrow()
                .getCommittedOffset()).isEqualTo(10L);
    }
}
