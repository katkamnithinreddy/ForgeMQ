package com.forgeMQ.forgeMQ.Service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupStatus;

@ExtendWith(MockitoExtension.class)
class ConsumerGroupServiceTest {

    @Mock
    private ConsumerGroupRepository consumerGroupRepository;

    @InjectMocks
    private ConsumerGroupService consumerGroupService;

    private ConsumerGroup group;

    @BeforeEach
    void setUp() {
        group = new ConsumerGroup("order-group");
        group.setId(1L);
    }

    // 1. Successfully create consumer group
    @Test
    void shouldCreateConsumerGroupSuccessfully() {

        when(consumerGroupRepository.existsByNames("order-group"))
                .thenReturn(false);

        when(consumerGroupRepository.save(any(ConsumerGroup.class)))
                .thenReturn(group);

        ConsumerGroup result =
                consumerGroupService.createGroup("order-group");

        assertNotNull(result);
        assertEquals(1L, result.getId());
        assertEquals("order-group", result.getName());

        verify(consumerGroupRepository).save(any(ConsumerGroup.class));
    }

    // 2. Prevent duplicate consumer group
    @Test
    void shouldThrowExceptionWhenConsumerGroupAlreadyExists() {

        when(consumerGroupRepository.existsByNames("order-group"))
                .thenReturn(true);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerGroupService.createGroup("order-group")
        );

        assertEquals(
                "Consumer Group already exists: order-group",
                exception.getMessage()
        );

        verify(consumerGroupRepository, never())
                .save(any(ConsumerGroup.class));
    }

    // 3. Verify saved consumer group details
    @Test
    void shouldSaveConsumerGroupWithCorrectDetails() {

        when(consumerGroupRepository.existsByNames("order-group"))
                .thenReturn(false);

        when(consumerGroupRepository.save(any(ConsumerGroup.class)))
                .thenAnswer(invocation -> {
                    ConsumerGroup savedGroup = invocation.getArgument(0);
                    savedGroup.setId(1L);
                    return savedGroup;
                });

        ConsumerGroup result =
                consumerGroupService.createGroup("order-group");

        ArgumentCaptor<ConsumerGroup> captor =
                ArgumentCaptor.forClass(ConsumerGroup.class);

        verify(consumerGroupRepository).save(captor.capture());

        ConsumerGroup savedGroup = captor.getValue();

        assertEquals("order-group", savedGroup.getName());
        assertNotNull(savedGroup.getCreatedAT());
        assertEquals(ConsumerGroupStatus.STABLE, savedGroup.getStatus());
        assertEquals(0L, savedGroup.getGeneration());

        assertEquals(1L, result.getId());
    }

    // 4. Retrieve all consumer groups
    @Test
    void shouldReturnAllConsumerGroups() {

        ConsumerGroup group2 = new ConsumerGroup("payment-group");
        group2.setId(2L);

        when(consumerGroupRepository.findAll())
                .thenReturn(List.of(group, group2));

        List<ConsumerGroup> result =
                consumerGroupService.getAllConsumerGroups();

        assertEquals(2, result.size());
        assertEquals("order-group", result.get(0).getName());
        assertEquals("payment-group", result.get(1).getName());

        verify(consumerGroupRepository).findAll();
    }

    // 5. Return empty list when no groups exist
    @Test
    void shouldReturnEmptyListWhenNoConsumerGroupsExist() {

        when(consumerGroupRepository.findAll())
                .thenReturn(List.of());

        List<ConsumerGroup> result =
                consumerGroupService.getAllConsumerGroups();

        assertNotNull(result);
        assertTrue(result.isEmpty());

        verify(consumerGroupRepository).findAll();
    }

    // 6. Verify duplicate check happens before saving
    @Test
    void shouldCheckDuplicateBeforeSavingConsumerGroup() {

        when(consumerGroupRepository.existsByNames("order-group"))
                .thenReturn(false);

        when(consumerGroupRepository.save(any(ConsumerGroup.class)))
                .thenReturn(group);

        consumerGroupService.createGroup("order-group");

        var order = inOrder(consumerGroupRepository);

        order.verify(consumerGroupRepository)
                .existsByNames("order-group");

        order.verify(consumerGroupRepository)
                .save(any(ConsumerGroup.class));
    }
}