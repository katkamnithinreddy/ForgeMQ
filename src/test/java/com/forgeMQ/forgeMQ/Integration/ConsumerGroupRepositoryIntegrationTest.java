package com.forgeMQ.forgeMQ.Integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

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

import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupStatus;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;

@SpringBootTest
@Testcontainers
@Transactional
class ConsumerGroupRepositoryIntegrationTest {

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
    private ConsumerGroupRepository consumerGroupRepository;

    @BeforeEach
    void setUp() {
        // No initial records required.
    }

    @Test
    void shouldStartSpringApplicationContext() {
        assertThat(consumerGroupRepository).isNotNull();
    }

    @Test
    void shouldSaveAndRetrieveConsumerGroup() {

        ConsumerGroup group = new ConsumerGroup("orders-group");

        ConsumerGroup savedGroup =
                consumerGroupRepository.saveAndFlush(group);

        ConsumerGroup retrievedGroup =
                consumerGroupRepository.findById(savedGroup.getId())
                        .orElseThrow();

        assertThat(retrievedGroup.getName()).isEqualTo("orders-group");
        assertThat(retrievedGroup.getId()).isNotNull();
        assertThat(retrievedGroup.getGeneration()).isEqualTo(0L);
        assertThat(retrievedGroup.getStatus())
                .isEqualTo(ConsumerGroupStatus.STABLE);
    }

    @Test
    void shouldFindConsumerGroupByName() {

        ConsumerGroup group =
                consumerGroupRepository.saveAndFlush(
                        new ConsumerGroup("payments-group"));

        ConsumerGroup retrievedGroup =
                consumerGroupRepository.findByNames("payments-group")
                        .orElseThrow();

        assertThat(retrievedGroup.getId()).isEqualTo(group.getId());
        assertThat(retrievedGroup.getName()).isEqualTo("payments-group");
    }

    @Test
    void shouldCheckConsumerGroupExistsByName() {

        consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("orders-group"));

        assertThat(
                consumerGroupRepository.existsByNames("orders-group")
        ).isTrue();

        assertThat(
                consumerGroupRepository.existsByNames("unknown-group")
        ).isFalse();
    }

    @Test
    void shouldRejectDuplicateConsumerGroupNames() {

        consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("orders-group"));

        ConsumerGroup duplicate =
                new ConsumerGroup("orders-group");

        assertThrows(
                DataIntegrityViolationException.class,
                () -> consumerGroupRepository.saveAndFlush(duplicate)
        );
    }

    @Test
    void shouldRetrieveAllConsumerGroups() {

        consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("orders-group"));

        consumerGroupRepository.saveAndFlush(
                new ConsumerGroup("payments-group"));

        List<ConsumerGroup> groups =
                consumerGroupRepository.findAll();

        assertThat(groups).hasSize(2);
    }

    @Test
    void shouldUpdateConsumerGroupStatus() {

        ConsumerGroup group =
                consumerGroupRepository.saveAndFlush(
                        new ConsumerGroup("orders-group"));

        group.setStatus(ConsumerGroupStatus.REBALANCING);

        consumerGroupRepository.flush();

        ConsumerGroup updatedGroup =
                consumerGroupRepository.findById(group.getId())
                        .orElseThrow();

        assertThat(updatedGroup.getStatus())
                .isEqualTo(ConsumerGroupStatus.REBALANCING);
    }

    @Test
    void shouldUpdateConsumerGroupGeneration() {

        ConsumerGroup group =
                consumerGroupRepository.saveAndFlush(
                        new ConsumerGroup("orders-group"));

        group.setGeneration(5L);

        consumerGroupRepository.flush();

        ConsumerGroup updatedGroup =
                consumerGroupRepository.findById(group.getId())
                        .orElseThrow();

        assertThat(updatedGroup.getGeneration()).isEqualTo(5L);
    }

    @Test
    void shouldFindConsumerGroupUsingPessimisticLock() {

        ConsumerGroup group =
                consumerGroupRepository.saveAndFlush(
                        new ConsumerGroup("orders-group"));

        ConsumerGroup lockedGroup =
                consumerGroupRepository.findByIdForUpdate(group.getId())
                        .orElseThrow();

        assertThat(lockedGroup.getId()).isEqualTo(group.getId());
        assertThat(lockedGroup.getName()).isEqualTo("orders-group");
    }
}