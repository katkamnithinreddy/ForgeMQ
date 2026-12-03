package com.forgeMQ.forgeMQ.Service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.forgeMQ.forgeMQ.Entity.*;
import com.forgeMQ.forgeMQ.Repository.*;

@ExtendWith(MockitoExtension.class)
class ConsumerRebalanceServiceTest {

    @Mock
    private ConsumerGroupRepository consumerGroupRepository;

    @Mock
    private ConsumerRepository consumerRepository;

    @Mock
    private PartitionRepository partitionRepository;

    @Mock
    private ConsumerPartitionAssignmentRepository assignmentRepository;

    @Mock
    private ConsumerGroupTopicRepository consumerGroupTopicRepository;

    @InjectMocks
    private ConsumerRebalanceService consumerRebalanceService;

    private ConsumerGroup group;
    private Topic topic;
    private Consumer consumerA;
    private Consumer consumerB;
    private Partition partition1;
    private Partition partition2;
    private Partition partition3;
    private ConsumerGroupTopic subscription;

    @BeforeEach
    void setUp() {

        group = new ConsumerGroup("order-group");
        group.setId(1L);
        group.setGeneration(1L);
        group.setStatus(ConsumerGroupStatus.REBALANCING);

        topic = new Topic();
        topic.setId(1L);
        topic.setName("orders");

        consumerA = new Consumer("consumer-A", topic);
        consumerA.setId(1L);
        consumerA.setConsumerGroup(group);
        consumerA.setStatus(ConsumerStatus.ACTIVE);

        consumerB = new Consumer("consumer-B", topic);
        consumerB.setId(2L);
        consumerB.setConsumerGroup(group);
        consumerB.setStatus(ConsumerStatus.ACTIVE);

        partition1 = new Partition();
        partition1.setId(101L);

        partition2 = new Partition();
        partition2.setId(102L);

        partition3 = new Partition();
        partition3.setId(103L);

        subscription = new ConsumerGroupTopic();
        subscription.setConsumerGroup(group);
        subscription.setTopic(topic);
    }

    @Test
    void shouldThrowExceptionWhenConsumerGroupDoesNotExist() {

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerRebalanceService.rebalance(1L)
        );

        assertEquals("Consumer group not found", exception.getMessage());

        verify(consumerRepository, never())
                .findByConsumerGroupAndStatus(any(), any());

        verify(assignmentRepository, never())
                .deleteByConsumerGroupId(anyLong());
    }
    @Test
    void shouldDeleteOldAssignmentsWhenNoActiveConsumersExist() {

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(group));

        when(consumerRepository.findByConsumerGroupAndStatus(
                group, ConsumerStatus.ACTIVE))
                .thenReturn(List.of());

        when(consumerGroupTopicRepository.findByConsumerGroup(group))
                .thenReturn(subscription);

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(List.of(partition1, partition2));

        consumerRebalanceService.rebalance(1L);

        assertEquals(2L, group.getGeneration());
        assertEquals(ConsumerGroupStatus.STABLE, group.getStatus());

        verify(assignmentRepository).deleteByConsumerGroupId(1L);

        verify(assignmentRepository, never())
                .save(any(ConsumerPartitionAssignment.class));
    }

    @Test
    void shouldAssignAllPartitionsToSingleConsumer() {

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(group));

        when(consumerRepository.findByConsumerGroupAndStatus(
                group, ConsumerStatus.ACTIVE))
                .thenReturn(List.of(consumerA));

        when(consumerGroupTopicRepository.findByConsumerGroup(group))
                .thenReturn(subscription);

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(List.of(partition1, partition2, partition3));

        consumerRebalanceService.rebalance(1L);

        ArgumentCaptor<ConsumerPartitionAssignment> captor =
                ArgumentCaptor.forClass(ConsumerPartitionAssignment.class);

        verify(assignmentRepository, times(3))
                .save(captor.capture());

        List<ConsumerPartitionAssignment> savedAssignments =
                captor.getAllValues();

        assertEquals(3, savedAssignments.size());

        for (ConsumerPartitionAssignment assignment : savedAssignments) {
            assertEquals(consumerA, assignment.getConsumer());
            assertEquals(group, assignment.getConsumerGroup());
            assertEquals(2L, assignment.getGeneration());
        }

        assertEquals(ConsumerGroupStatus.STABLE, group.getStatus());
    }

    @Test
    void shouldDistributePartitionsAmongConsumersUsingRoundRobin() {

        Partition partition4 = new Partition();
        partition4.setId(104L);

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(group));

        when(consumerRepository.findByConsumerGroupAndStatus(
                group, ConsumerStatus.ACTIVE))
                .thenReturn(List.of(consumerB, consumerA));

        when(consumerGroupTopicRepository.findByConsumerGroup(group))
                .thenReturn(subscription);

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(List.of(
                        partition4,
                        partition2,
                        partition1,
                        partition3
                ));

        consumerRebalanceService.rebalance(1L);

        ArgumentCaptor<ConsumerPartitionAssignment> captor =
                ArgumentCaptor.forClass(ConsumerPartitionAssignment.class);

        verify(assignmentRepository, times(4))
                .save(captor.capture());

        List<ConsumerPartitionAssignment> assignments =
                captor.getAllValues();

        assertEquals(4, assignments.size());

        assertEquals(consumerA, assignments.get(0).getConsumer());
        assertEquals(partition1, assignments.get(0).getPartition());

        assertEquals(consumerB, assignments.get(1).getConsumer());
        assertEquals(partition2, assignments.get(1).getPartition());

        assertEquals(consumerA, assignments.get(2).getConsumer());
        assertEquals(partition3, assignments.get(2).getPartition());

        assertEquals(consumerB, assignments.get(3).getConsumer());
        assertEquals(partition4, assignments.get(3).getPartition());

        for (ConsumerPartitionAssignment assignment : assignments) {
            assertEquals(2L, assignment.getGeneration());
        }

        assertEquals(ConsumerGroupStatus.STABLE, group.getStatus());
    }

    @Test
    void shouldDeleteOldAssignmentsBeforeSavingNewAssignments() {

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(group));

        when(consumerRepository.findByConsumerGroupAndStatus(
                group, ConsumerStatus.ACTIVE))
                .thenReturn(List.of(consumerA));

        when(consumerGroupTopicRepository.findByConsumerGroup(group))
                .thenReturn(subscription);

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(List.of(partition1));

        consumerRebalanceService.rebalance(1L);

        var order = inOrder(assignmentRepository);

        order.verify(assignmentRepository).deleteByConsumerGroupId(1L);

        order.verify(assignmentRepository)
                .save(any(ConsumerPartitionAssignment.class));
    }
}
