package com.forgeMQ.forgeMQ.Service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.time.LocalDateTime;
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
class ConsumerGroupPartitionOffsetServiceTest {

    @Mock
    private ConsumerGroupPartitionOffsetRepository offsetRepository;

    @Mock
    private ConsumerMessageAttemptRepository attemptRepository;

    @Mock
    private DeadLetterQueueRepository deadLetterQueueRepository;

    @InjectMocks
    private ConsumerGroupPartitionOffsetService offsetService;

    private ConsumerGroup group;
    private Partition partition;
    private ConsumerGroupPartitionOffset offset;
    private Topic topic;
    private Message message;
    private Consumer consumer;
    private ConsumerMessageAttempt attempt;

    @BeforeEach
    void setUp() {

        group = new ConsumerGroup("order-group");
        group.setId(1L);

        topic = new Topic();
        topic.setId(1L);
        topic.setName("orders");

        partition = new Partition();
        partition.setId(101L);

        offset = new ConsumerGroupPartitionOffset();
        offset.setId(1L);
        offset.setConsumerGroup(group);
        offset.setPartition(partition);
        offset.setCommittedOffset(-1L);
        offset.setLastUpdated(LocalDateTime.now());

        consumer = new Consumer("consumer-A", topic);
        consumer.setId(1L);
        consumer.setConsumerGroup(group);

        message = new Message(topic, "Order created");
        message.setId(100L);
        message.setPartition(partition);
        message.setPartitionOffset(0L);

        attempt = new ConsumerMessageAttempt(consumer, group, message);
    }

    // 1. Create initial offset when no record exists
    @Test
    void shouldCreateInitialOffsetWhenOffsetDoesNotExist() {

        when(offsetRepository.findByConsumerGroupAndPartition(group, partition))
                .thenReturn(Optional.empty());

        when(offsetRepository.save(any(ConsumerGroupPartitionOffset.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        ConsumerGroupPartitionOffset result =
                offsetService.getOrCreateConsumerGroupPartitionOffset(group, partition);

        assertNotNull(result);
        assertEquals(group, result.getConsumerGroup());
        assertEquals(partition, result.getPartition());
        assertEquals(-1L, result.getCommittedOffset());
        assertNotNull(result.getLastUpdated());

        verify(offsetRepository).save(any(ConsumerGroupPartitionOffset.class));
    }

    // 2. Return existing offset without creating another record
    @Test
    void shouldReturnExistingOffsetWithoutCreatingNewRecord() {

        when(offsetRepository.findByConsumerGroupAndPartition(group, partition))
                .thenReturn(Optional.of(offset));

        ConsumerGroupPartitionOffset result =
                offsetService.getOrCreateConsumerGroupPartitionOffset(group, partition);

        assertSame(offset, result);
        assertEquals(-1L, result.getCommittedOffset());

        verify(offsetRepository, never())
                .save(any(ConsumerGroupPartitionOffset.class));
    }

    // 3. Commit a specific offset
    @Test
    void shouldCommitOffsetSuccessfully() {

        when(offsetRepository.findByConsumerGroupAndPartition(group, partition))
                .thenReturn(Optional.of(offset));

        offsetService.commitOffset(group, partition, 5L);

        assertEquals(5L, offset.getCommittedOffset());
        assertNotNull(offset.getLastUpdated());

        verify(offsetRepository).save(offset);
    }

    // 4. Create offset before committing when no record exists
    @Test
    void shouldCreateOffsetBeforeCommittingWhenRecordDoesNotExist() {

        when(offsetRepository.findByConsumerGroupAndPartition(group, partition))
                .thenReturn(Optional.empty());

        when(offsetRepository.save(any(ConsumerGroupPartitionOffset.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        offsetService.commitOffset(group, partition, 3L);

        ArgumentCaptor<ConsumerGroupPartitionOffset> captor =
                ArgumentCaptor.forClass(ConsumerGroupPartitionOffset.class);

        verify(offsetRepository, times(2)).save(captor.capture());

        ConsumerGroupPartitionOffset savedOffset =
                captor.getAllValues().get(1);

        assertEquals(3L, savedOffset.getCommittedOffset());
        assertEquals(group, savedOffset.getConsumerGroup());
        assertEquals(partition, savedOffset.getPartition());
    }

    // 5. Throw exception when offset record does not exist during advancement
    @Test
    void shouldThrowExceptionWhenOffsetDoesNotExistDuringAdvancement() {

        when(offsetRepository.findForUpdate(group, partition))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> offsetService.advanceCommittedOffset(group, partition)
        );

        assertEquals("Offset not found", exception.getMessage());

        verify(offsetRepository, never())
                .save(any(ConsumerGroupPartitionOffset.class));
    }

    // 6. Advance offset when next message is ACKED
    @Test
    void shouldAdvanceOffsetWhenNextMessageIsAcknowledged() {

        offset.setCommittedOffset(-1L);

        when(offsetRepository.findForUpdate(group, partition))
                .thenReturn(Optional.of(offset));

        when(attemptRepository.existsAckedAttempt(
                group, partition, 0L, ProcessingStatus.ACKED))
                .thenReturn(true);

        when(attemptRepository.existsAckedAttempt(
                group, partition, 1L, ProcessingStatus.ACKED))
                .thenReturn(false);

        when(attemptRepository
                .findByConsumerGroupIdAndMessagePartitionIdAndMessagePartitionOffset(
                        1L, 101L, 1L))
                .thenReturn(Optional.empty());

        offsetService.advanceCommittedOffset(group, partition);

        assertEquals(0L, offset.getCommittedOffset());

        verify(offsetRepository).save(offset);
    }

    // 7. Do not advance when next message is not ACKED
    @Test
    void shouldNotAdvanceOffsetWhenNextMessageIsNotAcknowledged() {

        offset.setCommittedOffset(-1L);

        when(offsetRepository.findForUpdate(group, partition))
                .thenReturn(Optional.of(offset));

        when(attemptRepository.existsAckedAttempt(
                group, partition, 0L, ProcessingStatus.ACKED))
                .thenReturn(false);

        when(attemptRepository
                .findByConsumerGroupIdAndMessagePartitionIdAndMessagePartitionOffset(
                        1L, 101L, 0L))
                .thenReturn(Optional.empty());

        offsetService.advanceCommittedOffset(group, partition);

        assertEquals(-1L, offset.getCommittedOffset());

        verify(offsetRepository, never())
                .save(any(ConsumerGroupPartitionOffset.class));
    }

    // 8. Advance offset when FAILED message exists in DLQ
    @Test
    void shouldAdvanceOffsetWhenFailedMessageExistsInDLQ() {

        attempt.setStatus(ProcessingStatus.FAILED);
        offset.setCommittedOffset(-1L);

        when(offsetRepository.findForUpdate(group, partition))
                .thenReturn(Optional.of(offset));

        when(attemptRepository.existsAckedAttempt(
                group, partition, 0L, ProcessingStatus.ACKED))
                .thenReturn(false);

        when(attemptRepository
                .findByConsumerGroupIdAndMessagePartitionIdAndMessagePartitionOffset(
                        1L, 101L, 0L))
                .thenReturn(Optional.of(attempt));

        when(deadLetterQueueRepository
                .existsByConsumer_ConsumerGroup_IdAndMessage_Id(1L, 100L))
                .thenReturn(true);

        when(attemptRepository.existsAckedAttempt(
                group, partition, 1L, ProcessingStatus.ACKED))
                .thenReturn(false);

        when(attemptRepository
                .findByConsumerGroupIdAndMessagePartitionIdAndMessagePartitionOffset(
                        1L, 101L, 1L))
                .thenReturn(Optional.empty());

        offsetService.advanceCommittedOffset(group, partition);

        assertEquals(0L, offset.getCommittedOffset());

        verify(deadLetterQueueRepository)
                .existsByConsumer_ConsumerGroup_IdAndMessage_Id(1L, 100L);

        verify(offsetRepository).save(offset);
    }

    // 9. Do not advance FAILED message when it is not in DLQ
    @Test
    void shouldNotAdvanceOffsetWhenFailedMessageIsNotInDLQ() {

        attempt.setStatus(ProcessingStatus.FAILED);
        offset.setCommittedOffset(-1L);

        when(offsetRepository.findForUpdate(group, partition))
                .thenReturn(Optional.of(offset));

        when(attemptRepository.existsAckedAttempt(
                group, partition, 0L, ProcessingStatus.ACKED))
                .thenReturn(false);

        when(attemptRepository
                .findByConsumerGroupIdAndMessagePartitionIdAndMessagePartitionOffset(
                        1L, 101L, 0L))
                .thenReturn(Optional.of(attempt));

        when(deadLetterQueueRepository
                .existsByConsumer_ConsumerGroup_IdAndMessage_Id(1L, 100L))
                .thenReturn(false);

        offsetService.advanceCommittedOffset(group, partition);

        assertEquals(-1L, offset.getCommittedOffset());

        verify(offsetRepository, never())
                .save(any(ConsumerGroupPartitionOffset.class));
    }
}