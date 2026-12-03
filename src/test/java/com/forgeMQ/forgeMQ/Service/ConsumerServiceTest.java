package com.forgeMQ.forgeMQ.Service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.forgeMQ.forgeMQ.DTOs.AckRequestDTO;
import com.forgeMQ.forgeMQ.DTOs.ConsumerRequestDTO;
import com.forgeMQ.forgeMQ.DTOs.ConsumerResponseDTO;
import com.forgeMQ.forgeMQ.Entity.Consumer;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupPartitionOffset;
import com.forgeMQ.forgeMQ.Entity.ConsumerMessageAttempt;
import com.forgeMQ.forgeMQ.Entity.ConsumerPartitionAssignment;
import com.forgeMQ.forgeMQ.Entity.ConsumerStatus;
import com.forgeMQ.forgeMQ.Entity.DeadLetterQueue;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.ProcessingStatus;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerMessageAttemptRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerOffsetRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerRepository;
import com.forgeMQ.forgeMQ.Repository.DeadLetterQueueRepository;
import com.forgeMQ.forgeMQ.Repository.MessageRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerPartitionAssignmentRepository;
import com.forgeMQ.forgeMQ.Entity.Message;


@ExtendWith(MockitoExtension.class)
class ConsumerServiceTest {

    @Mock
    private ConsumerRepository consumerRepository;

    @Mock
    private TopicRepository topicRepository;

    @Mock
    private ConsumerGroupRepository consumerGroupRepository;

    @Mock
    private ConsumerOffsetRepository consumerOffsetRepository;

    @Mock
    private MessageRepository messageRepository;

    @Mock
    private ConsumerMessageAttemptRepository consumerMessageAttemptRepository;

    @Mock
    private DeadLetterQueueRepository deadLetterQueueRepository;

    @Mock
    private ConsumerGroupPartitionOffsetService consumerGroupPartitionOffsetService;

    @Mock
    private ConsumerPartitionAssignmentRepository consumerPartitionAssignmentRepository;

    @Mock
    private ConsumerRebalanceService consumerRebalanceService;

    @InjectMocks
    private ConsumerService consumerService;

    private Topic topic;
    private ConsumerGroup consumerGroup;
    private ConsumerRequestDTO requestDTO;
    private Consumer consumer;
    private ConsumerGroup group;
    private Partition partition;
    private ConsumerPartitionAssignment assignment;
    private ConsumerGroupPartitionOffset groupOffset;
    private Message message;
    private ConsumerMessageAttempt attempt;

    @BeforeEach
    void setUp() {
        topic = new Topic();
        topic.setId(1L);
        topic.setName("orders");

        // Consumer
        consumer = new Consumer("consumer-A", topic);
        consumer.setId(1L);

        consumerGroup = new ConsumerGroup("order-group");
        consumerGroup.setId(1L);
        consumerGroup.setGeneration(1L);

        consumer.setConsumerGroup(consumerGroup);

        // Partition
        partition = new Partition();
        partition.setId(101L);

        // Assignment
        assignment = new ConsumerPartitionAssignment();
        assignment.setConsumer(consumer);
        assignment.setPartition(partition);
        assignment.setGeneration(1L);

        // Group Offset
        groupOffset = new ConsumerGroupPartitionOffset();
        groupOffset.setCommittedOffset(-1L);

        // Message
        message = new Message(topic, "Order created");
        message.setId(100L);
        message.setPartition(partition);
        message.setPartitionOffset(0L);

        // Processing Attempt
        attempt = new ConsumerMessageAttempt(consumer, consumerGroup, message);

        requestDTO = new ConsumerRequestDTO();
        requestDTO.setName("consumer-A");
        requestDTO.setTopicname("orders");
        requestDTO.setConsumerGroupName("order-group");
    }

    private void mockMessageFetching() {
        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(consumerGroup));

        when(consumerPartitionAssignmentRepository.findByConsumerId(1L))
                .thenReturn(List.of(assignment));

        when(consumerGroupPartitionOffsetService
                .getOrCreateConsumerGroupPartitionOffset(consumerGroup, partition))
                .thenReturn(groupOffset);

        when(messageRepository.findByPartitionAndPartitionOffset(partition, 0L))
                .thenReturn(Optional.of(message));
    }

    @Test
    void shouldCreateConsumerSuccessfully() {

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(consumerGroupRepository.findByNames("order-group"))
                .thenReturn(Optional.of(consumerGroup));

        when(consumerRepository.save(any(Consumer.class)))
                .thenAnswer(invocation -> {
                    Consumer consumer = invocation.getArgument(0);
                    consumer.setId(10L);
                    return consumer;
                });

        ConsumerResponseDTO response = consumerService.createConsumer(requestDTO);

        assertNotNull(response);
        assertEquals(10L, response.getId());
        assertEquals("consumer-A", response.getName());
        assertEquals(1L, response.getTopic());

        verify(consumerRepository).save(any(Consumer.class));
        verify(consumerRebalanceService).rebalance(1L);
    }

    @Test
    void shouldThrowExceptionWhenTopicDoesNotExist() {

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.empty());

        when(consumerGroupRepository.findByNames("order-group"))
                .thenReturn(Optional.of(consumerGroup));

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.createConsumer(requestDTO)
        );

        assertEquals(
                "Topic not found with name: orders",
                exception.getMessage()
        );

        verify(consumerRepository, never()).save(any());
        verify(consumerRebalanceService, never()).rebalance(any());
    }

    @Test
    void shouldThrowExceptionWhenConsumerGroupDoesNotExist() {

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.getMessagesForConsumer(1L)
        );

        assertEquals("Consumer group not found", exception.getMessage());

        verify(consumerPartitionAssignmentRepository, never())
                .findByConsumerId(any());
    }

    @Test
    void shouldVerifyConsumerIsSavedWithCorrectDetails() {

        mockMessageFetching();
        when(consumerRepository.save(any(Consumer.class)))
                .thenAnswer(invocation -> {
                        Consumer savedConsumer = invocation.getArgument(0);
                        savedConsumer.setId(10L);
                        return savedConsumer;
                });

        ConsumerResponseDTO response = consumerService.createConsumer(requestDTO);
        // Check response data
        assertNotNull(response);
        assertEquals(10L, response.getId());
        assertEquals("consumer-A", response.getName());
        assertEquals(1L, response.getTopic());

        // Check saved consumer data
        ArgumentCaptor<Consumer> captor =
                ArgumentCaptor.forClass(Consumer.class);

        verify(consumerRepository).save(captor.capture());

        Consumer savedConsumer = captor.getValue();

        assertEquals("consumer-A", savedConsumer.getName());
        assertEquals(topic, savedConsumer.getTopic());
        assertEquals(group, savedConsumer.getConsumerGroup());

        // Verify rebalancing
        verify(consumerRebalanceService).rebalance(1L);
    }

    @Test
    void shouldTriggerRebalancingAfterConsumerCreation() {

        mockMessageFetching();
        

        when(consumerRepository.save(any(Consumer.class)))
                .thenAnswer(invocation -> {
                    Consumer consumer = invocation.getArgument(0);
                    consumer.setId(10L);
                    consumer.setTopic(topic);
                    return consumer;
                });

        consumerService.createConsumer(requestDTO);

        verify(consumerRebalanceService).rebalance(1L);
    }

    @Test
    void shouldReturnAllConsumers() {

        //consumer in setUp()
        Consumer consumer2 = new Consumer("consumer-B", topic);
        consumer2.setId(2L);

        when(consumerRepository.findAll())
                .thenReturn(List.of(consumer, consumer2));

        List<ConsumerResponseDTO> response = consumerService.getAllConsumers();

        assertEquals(2, response.size());

        assertEquals("consumer-A", response.get(0).getName());
        assertEquals("consumer-B", response.get(1).getName());

        assertEquals(1L, response.get(0).getId());
        assertEquals(2L, response.get(1).getId());

        verify(consumerRepository).findAll();
    }

    @Test
    void shouldReturnEmptyListWhenNoConsumersExist() {

        when(consumerRepository.findAll())
                .thenReturn(List.of());

        List<ConsumerResponseDTO> response =
                consumerService.getAllConsumers();

        assertNotNull(response);
        assertTrue(response.isEmpty());

        verify(consumerRepository).findAll();
    }

    @Test
    void shouldReturnConsumersByTopicName() {

        //consumer in setUp()
        Consumer consumer2 = new Consumer("consumer-B", topic);
        consumer2.setId(2L);

        when(consumerRepository.findByTopicName("orders"))
                .thenReturn(List.of(consumer, consumer2));

        List<ConsumerResponseDTO> response =
                consumerService.getConsumersByTopicName("orders");

        assertEquals(2, response.size());

        assertEquals("consumer-A", response.get(0).getName());
        assertEquals("consumer-B", response.get(1).getName());

        verify(consumerRepository).findByTopicName("orders");
    }

    @Test
    void shouldReturnEmptyListWhenTopicHasNoConsumers() {

        when(consumerRepository.findByTopicName("payments"))
                .thenReturn(List.of());

        List<ConsumerResponseDTO> response =
                consumerService.getConsumersByTopicName("payments");

        assertNotNull(response);
        assertTrue(response.isEmpty());

        verify(consumerRepository).findByTopicName("payments");
    }

    @Test
    void shouldThrowExceptionWhenConsumerDoesNotExist() {

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.getMessagesForConsumer(1L)
        );

        assertEquals(
                "Consumer not found with id: 1",
                exception.getMessage()
        );

        verify(consumerRepository).findById(1L);
        verify(consumerGroupRepository, never()).findByIdForUpdate(any());
    }

    @Test
    void shouldThrowExceptionWhenConsumerIsInactive() {

        consumer.setStatus(ConsumerStatus.INACTIVE);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.getMessagesForConsumer(1L)
        );

        assertEquals(
                "Inactive consumer cannot fetch messages",
                exception.getMessage()
        );

        verify(consumerGroupRepository, never()).findByIdForUpdate(any());
    }

    @Test
    void shouldReturnEmptyListWhenConsumerHasNoAssignments() {


        when(consumerPartitionAssignmentRepository.findByConsumerId(1L))
                .thenReturn(List.of());

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        assertNotNull(response);
        assertTrue(response.isEmpty());

        verify(consumerPartitionAssignmentRepository)
                .findByConsumerId(1L);

        verify(messageRepository, never())
                .findByPartitionAndPartitionOffset(any(), any());
    }

    @Test
    void shouldDeliverMessageForFirstTime() {

        mockMessageFetching();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.empty());

        // Act

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        // Assert

        assertEquals(1, response.size());

        assertEquals(100L, response.get(0).getId());

        verify(consumerMessageAttemptRepository).save(
                argThat(attempt ->
                        attempt.getStatus() == ProcessingStatus.PROCESSING
                        && attempt.getConsumer().equals(consumer)
                        && attempt.getMessage().equals(message)
                )
        );
    }

    @Test
    void shouldNotRedeliverMessageWhenLeaseIsValid() {

        attempt.setStatus(ProcessingStatus.PROCESSING);
        attempt.setLeaseUntil(LocalDateTime.now().plusSeconds(60));

        mockMessageFetching();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        // Act

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        // Assert

        assertTrue(response.isEmpty());

        verify(consumerMessageAttemptRepository, never())
                .save(any(ConsumerMessageAttempt.class));
    }

    @Test
    void shouldRedeliverMessageWhenLeaseExpires() {

        attempt.setStatus(ProcessingStatus.PROCESSING);

        // Lease expired
        attempt.setLeaseUntil(LocalDateTime.now().minusSeconds(60));

        mockMessageFetching();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        // Act

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        // Assert

        assertEquals(1, response.size());

        assertEquals(100L, response.get(0).getId());

        assertEquals(
                ProcessingStatus.PROCESSING,
                attempt.getStatus()
        );

        assertTrue(attempt.getLeaseUntil().isAfter(LocalDateTime.now()));

        verify(consumerMessageAttemptRepository).save(attempt);
    }
    
    @Test
    void shouldNotRedeliverAcknowledgedMessage() {

        // Arrange
        attempt.setStatus(ProcessingStatus.ACKED);

        mockMessageFetching();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        // Act
        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        // Assert
        assertTrue(response.isEmpty());

        verify(consumerMessageAttemptRepository, never())
                .save(any(ConsumerMessageAttempt.class));
    }

    @Test
    void shouldNotRedeliverFailedMessage() {

        // Arrange
        attempt.setStatus(ProcessingStatus.FAILED);

        mockMessageFetching();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        // Act
        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        // Assert
        assertTrue(response.isEmpty());

        verify(consumerMessageAttemptRepository, never())
                .save(any(ConsumerMessageAttempt.class));
    }

    @Test
    void shouldNotDeliverMessageWhenStatusIsRetrying() {

        attempt.setStatus(ProcessingStatus.RETRYING);

        mockMessageFetching();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        assertTrue(response.isEmpty());

        verify(consumerMessageAttemptRepository, never())
                .save(any(ConsumerMessageAttempt.class));
    
    }

    @Test
    void shouldRedeliverMessageWhenStatusIsReadyForRetry() {

        attempt.setStatus(ProcessingStatus.READY_FOR_RETRY);
        attempt.setNextRetryAt(LocalDateTime.now().minusSeconds(10));

        mockMessageFetching();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        assertEquals(1, response.size());

        assertEquals(ProcessingStatus.PROCESSING, attempt.getStatus());

        assertEquals(consumer, attempt.getConsumer());

        assertNull(attempt.getNextRetryAt());

        assertTrue(attempt.getLeaseUntil().isAfter(LocalDateTime.now()));

        verify(consumerMessageAttemptRepository).save(attempt);
    }

    @Test
    void shouldIgnoreAssignmentWithStaleGeneration() {

        assignment.setGeneration(1L);
        consumerGroup.setGeneration(2L);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(consumerGroup));

        when(consumerPartitionAssignmentRepository.findByConsumerId(1L))
                .thenReturn(List.of(assignment));

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        assertTrue(response.isEmpty());

        verify(consumerGroupPartitionOffsetService, never())
                .getOrCreateConsumerGroupPartitionOffset(any(), any());

        verify(messageRepository, never())
                .findByPartitionAndPartitionOffset(any(), any());
    }

    @Test
    void shouldReturnEmptyWhenMessageIsNotAvailable() {

        mockMessageFetching();

        when(messageRepository.findByPartitionAndPartitionOffset(partition, 0L))
                .thenReturn(Optional.empty());

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        assertTrue(response.isEmpty());

        verify(consumerMessageAttemptRepository, never())
                .save(any(ConsumerMessageAttempt.class));
    }

    @Test
    void shouldFetchMessagesFromMultiplePartitions() {

        Partition partition2 = new Partition();
        partition2.setId(102L);

        ConsumerPartitionAssignment assignment2 =
                new ConsumerPartitionAssignment();

        assignment2.setConsumer(consumer);
        assignment2.setPartition(partition2);
        assignment2.setGeneration(1L);

        ConsumerGroupPartitionOffset groupOffset2 =
                new ConsumerGroupPartitionOffset();
        groupOffset2.setCommittedOffset(-1L);
        Message message2 = new Message(topic, "Payment completed");
        message2.setId(101L);
        message2.setPartition(partition2);
        message2.setPartitionOffset(0L);

        mockMessageFetching();

        when(consumerPartitionAssignmentRepository.findByConsumerId(1L))
                .thenReturn(List.of(assignment, assignment2));

        when(messageRepository.findByPartitionAndPartitionOffset(partition2, 0L))
                .thenReturn(Optional.of(message2));

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.empty());

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 101L))
                .thenReturn(Optional.empty());

        List<Message> response =
                consumerService.getMessagesForConsumer(1L);

        assertEquals(2, response.size());

        assertEquals(100L, response.get(0).getId());
        assertEquals(101L, response.get(1).getId());

        verify(consumerMessageAttemptRepository, times(2))
                .save(any(ConsumerMessageAttempt.class));
    }

    //Acknowledgment and failure handling tests can be added here.
    private void mockAckDependencies() {

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(message));

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(consumerGroup));

        when(consumerPartitionAssignmentRepository
                .findByConsumerGroupIdAndPartitionId(1L, 101L))
                .thenReturn(Optional.of(assignment));

        when(consumerGroupPartitionOffsetService
                .getOrCreateConsumerGroupPartitionOffset(consumerGroup, partition))
                .thenReturn(groupOffset);
    }

    @Test
    void shouldAcknowledgeMessageSuccessfully() {

        // Arrange

        attempt.setStatus(ProcessingStatus.PROCESSING);
        attempt.setLeaseUntil(LocalDateTime.now().plusSeconds(30));

        AckRequestDTO ackRequestDTO = new AckRequestDTO();
        ackRequestDTO.setMessageId(100L);
        ackRequestDTO.setGeneration(1L);

        mockAckDependencies();

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        // Act

        consumerService.acknowledgeMessages(1L, ackRequestDTO);

        // Assert

        assertEquals(ProcessingStatus.ACKED, attempt.getStatus());

        assertNull(attempt.getLeaseUntil());

        assertNull(attempt.getNextRetryAt());

        verify(consumerMessageAttemptRepository).save(attempt);

        verify(consumerGroupPartitionOffsetService)
                .advanceCommittedOffset(consumerGroup, partition);
    }

    @Test
    void shouldThrowExceptionWhenConsumerDoesNotExistDuringAck() {

        AckRequestDTO ackRequestDTO = new AckRequestDTO();
        ackRequestDTO.setMessageId(100L);
        ackRequestDTO.setGeneration(1L);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, ackRequestDTO)
        );

        assertEquals(
                "Consumer not found with id: 1",
                exception.getMessage()
        );

        verify(messageRepository, never()).findById(any());

        verify(consumerMessageAttemptRepository, never())
                .save(any());
    }

    @Test
    void shouldThrowExceptionWhenMessageDoesNotExistDuringAck() {

        AckRequestDTO ackRequestDTO = new AckRequestDTO();
        ackRequestDTO.setMessageId(100L);
        ackRequestDTO.setGeneration(1L);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, ackRequestDTO)
        );

        assertEquals(
                "Message not found with id: 100",
                exception.getMessage()
        );

        verify(consumerGroupRepository, never())
                .findByIdForUpdate(any());
    }

    @Test
    void shouldThrowExceptionWhenMessageBelongsToDifferentTopic() {

        Topic anotherTopic = new Topic();
        anotherTopic.setId(2L);
        anotherTopic.setName("payments");

        Message anotherMessage = new Message(
                anotherTopic,
                "Payment completed"
        );

        anotherMessage.setId(100L);

        AckRequestDTO ackRequestDTO = new AckRequestDTO();
        ackRequestDTO.setMessageId(100L);
        ackRequestDTO.setGeneration(1L);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(anotherMessage));

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, ackRequestDTO)
        );

        assertTrue(exception.getMessage().contains(
                "does not belong to the topic"
        ));

        verify(consumerGroupRepository, never())
                .findByIdForUpdate(any());
    }

    @Test
    void shouldRejectAckWithStaleGeneration() {

        group.setGeneration(2L);

        AckRequestDTO ackRequestDTO = new AckRequestDTO();
        ackRequestDTO.setMessageId(100L);
        ackRequestDTO.setGeneration(1L);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(message));

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.of(group));

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, ackRequestDTO)
        );

        assertEquals(
                "Stale consumer generation. Please rejoin the group.",
                exception.getMessage()
        );

        verify(consumerPartitionAssignmentRepository, never())
                .findByConsumerGroupIdAndPartitionId(any(), any());
    }

    @Test
    void shouldThrowExceptionWhenConsumerGroupDoesNotExistDuringAck() {

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setGeneration(1L);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(message));

        when(consumerGroupRepository.findByIdForUpdate(1L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, dto)
        );

        assertEquals("Consumer group not found", exception.getMessage());

        verify(consumerPartitionAssignmentRepository, never())
                .findByConsumerGroupIdAndPartitionId(any(), any());
    }

    @Test
    void shouldThrowExceptionWhenPartitionIsNotAssigned() {

        mockAckDependencies();

        when(consumerPartitionAssignmentRepository
                .findByConsumerGroupIdAndPartitionId(1L, 101L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, new AckRequestDTO() {{
                    setMessageId(100L);
                    setGeneration(1L);
                }})
        );

        assertEquals("Partition is not assigned", exception.getMessage());

        verify(consumerMessageAttemptRepository, never())
                .save(any());
    }

    @Test
    void shouldThrowExceptionWhenAnotherConsumerOwnsPartition() {
        mockAckDependencies();

        Consumer anotherConsumer = new Consumer("consumer-B", topic);
        anotherConsumer.setId(2L);

        assignment.setConsumer(anotherConsumer);

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setGeneration(1L);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, dto)
        );

        assertEquals("Consumer does not own this partition", exception.getMessage());
    }


    @Test
    void shouldThrowExceptionWhenAssignmentGenerationIsStale() {
        mockAckDependencies();

        assignment.setGeneration(0L);

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setGeneration(1L);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, dto)
        );

        assertEquals("Stale partition assignment", exception.getMessage());
    }

    @Test
    void shouldReturnWhenMessageIsAlreadyAcknowledged() {
        mockAckDependencies();

        attempt.setStatus(ProcessingStatus.ACKED);

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setGeneration(1L);

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        assertDoesNotThrow(
                () -> consumerService.acknowledgeMessages(1L, dto)
        );

        verify(consumerMessageAttemptRepository, never()).save(any());
        verify(consumerGroupPartitionOffsetService, never())
                .advanceCommittedOffset(any(), any());
    }

    @Test
    void shouldThrowExceptionWhenMessageOffsetIsAlreadyCommitted() {
        mockAckDependencies();

        groupOffset.setCommittedOffset(0L);

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setGeneration(1L);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, dto)
        );

        assertTrue(exception.getMessage().contains("already been acknowledged"));
    }

    @Test
    void shouldThrowExceptionWhenConsumerMessageAttemptDoesNotExist() {
        mockAckDependencies();

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setGeneration(1L);

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, dto)
        );

        assertTrue(exception.getMessage().contains("Consumer message attempt not found"));
    }

    @Test
    void shouldThrowExceptionWhenAttemptIsInInvalidState() {
        mockAckDependencies();

        attempt.setStatus(ProcessingStatus.RETRYING);

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setGeneration(1L);

        when(consumerMessageAttemptRepository
                .findByConsumerGroupIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.acknowledgeMessages(1L, dto)
        );

        assertTrue(exception.getMessage().contains("not in a valid state"));
    }

    //NAck tests can be added here.
    
    @Test
    void shouldThrowExceptionWhenConsumerDoesNotExistForNack() {

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.negativeAcknowledgeMessages(1L, dto)
        );

        assertEquals("Consumer not found with id: 1", exception.getMessage());

        verify(messageRepository, never()).findById(anyLong());
        verify(consumerMessageAttemptRepository, never()).save(any());
    }

    @Test
    void shouldThrowExceptionWhenMessageBelongsToAnotherTopic() {

        Topic anotherTopic = new Topic();
        anotherTopic.setId(2L);
        anotherTopic.setName("payments");

        message.setTopic(anotherTopic);

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setErrorMessage("Processing failed");

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(message));

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.negativeAcknowledgeMessages(1L, dto)
        );

        assertTrue(exception.getMessage().contains("does not belong to the topic"));

        verify(consumerMessageAttemptRepository, never()).save(any());
    }

    @Test
    void shouldThrowExceptionWhenConsumerAttemptDoesNotExist() {

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setErrorMessage("Processing failed");

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(message));

        when(consumerMessageAttemptRepository
                .findByConsumerIdAndMessageId(1L, 100L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.negativeAcknowledgeMessages(1L, dto)
        );

        assertTrue(exception.getMessage().contains("Consumer offset not found"));

        verify(consumerMessageAttemptRepository, never()).save(any());
    }

    @Test
    void shouldScheduleRetryWhenMessageIsNacked() {

        attempt.setRetryCount(0);
        attempt.setStatus(ProcessingStatus.PROCESSING);
        attempt.setLeaseUntil(LocalDateTime.now().plusSeconds(30));

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setErrorMessage("Database connection failed");

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(message));

        when(consumerMessageAttemptRepository
                .findByConsumerIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        consumerService.negativeAcknowledgeMessages(1L, dto);

        assertEquals(ProcessingStatus.RETRYING, attempt.getStatus());
        assertEquals(1, attempt.getRetryCount());
        assertNotNull(attempt.getNextRetryAt());
        assertEquals("Database connection failed", attempt.getLastErrorMessage());
        assertNull(attempt.getLeaseUntil());

        verify(consumerMessageAttemptRepository).save(attempt);
        verify(deadLetterQueueRepository, never()).save(any());
    }

    @Test
    void shouldMoveMessageToDLQWhenMaximumRetriesReached() {

        attempt.setRetryCount(5);
        attempt.setLastErrorMessage("Previous failure");

        AckRequestDTO dto = new AckRequestDTO();
        dto.setMessageId(100L);
        dto.setErrorMessage("Final processing failure");

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        when(messageRepository.findById(100L))
                .thenReturn(Optional.of(message));

        when(consumerMessageAttemptRepository
                .findByConsumerIdAndMessageId(1L, 100L))
                .thenReturn(Optional.of(attempt));

        consumerService.negativeAcknowledgeMessages(1L, dto);

        assertEquals(ProcessingStatus.FAILED, attempt.getStatus());
        assertEquals(5, attempt.getRetryCount());
        assertEquals("Final processing failure", attempt.getLastErrorMessage());

        verify(deadLetterQueueRepository).save(any(DeadLetterQueue.class));
        verify(consumerMessageAttemptRepository).save(attempt);
    }

    //HeartBeat 

    @Test
    void shouldUpdateConsumerHeartbeatSuccessfully() {

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.of(consumer));

        consumer.setStatus(ConsumerStatus.INACTIVE);

        consumerService.heartbeat(1L);

        assertEquals(ConsumerStatus.ACTIVE, consumer.getStatus());
        assertNotNull(consumer.getLastHeartbeat());

        verify(consumerRepository).save(consumer);
    }

    @Test
    void shouldThrowExceptionWhenConsumerNotFoundForHeartbeat() {

        when(consumerRepository.findById(1L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumerService.heartbeat(1L)
        );

        assertEquals("Consumer not found", exception.getMessage());

        verify(consumerRepository, never()).save(any());
    }

    @Test
    void shouldMarkExpiredConsumersAsInactive() {

        consumer.setStatus(ConsumerStatus.ACTIVE);
        consumer.setLastHeartbeat(LocalDateTime.now().minusSeconds(60));

        when(consumerRepository.findByStatusAndLastHeartbeatBefore(
                eq(ConsumerStatus.ACTIVE), any(LocalDateTime.class)))
                .thenReturn(List.of(consumer));

        consumerService.markInactiveConsumers();

        assertEquals(ConsumerStatus.INACTIVE, consumer.getStatus());

        verify(consumerRepository).save(consumer);
    }

    @Test
    void shouldNotUpdateConsumersWhenNoExpiredConsumersExist() {

        when(consumerRepository.findByStatusAndLastHeartbeatBefore(
                eq(ConsumerStatus.ACTIVE), any(LocalDateTime.class)))
                .thenReturn(List.of());

        assertDoesNotThrow(
                () -> consumerService.markInactiveConsumers()
        );

        verify(consumerRepository, never()).save(any());
    }

    @Test
    void shouldReturnGroupIdsOfInactiveConsumers() {

        Consumer consumerB = new Consumer("consumer-B", topic);
        consumerB.setId(2L);
        consumerB.setConsumerGroup(group);
        consumerB.setStatus(ConsumerStatus.ACTIVE);

        consumer.setLastHeartbeat(LocalDateTime.now().minusSeconds(60));
        consumerB.setLastHeartbeat(LocalDateTime.now().minusSeconds(60));

        when(consumerRepository.findByStatusAndLastHeartbeatBefore(
                eq(ConsumerStatus.ACTIVE), any(LocalDateTime.class)))
                .thenReturn(List.of(consumer, consumerB));

        List<Long> result = consumerService.markInactiveAndReturnGroupIds();

        assertEquals(1, result.size());
        assertEquals(1L, result.get(0));

        assertEquals(ConsumerStatus.INACTIVE, consumer.getStatus());
        assertEquals(ConsumerStatus.INACTIVE, consumerB.getStatus());
    }

    @Test
    void shouldReturnDistinctGroupIdsForInactiveConsumers() {

        ConsumerGroup anotherGroup = new ConsumerGroup("payment-group");
        anotherGroup.setId(2L);

        Consumer consumerB = new Consumer("consumer-B", topic);
        consumerB.setId(2L);
        consumerB.setConsumerGroup(anotherGroup);

        when(consumerRepository.findByStatusAndLastHeartbeatBefore(
                eq(ConsumerStatus.ACTIVE), any(LocalDateTime.class)))
                .thenReturn(List.of(consumer, consumerB));

        List<Long> result = consumerService.markInactiveAndReturnGroupIds();

        assertEquals(2, result.size());
        assertTrue(result.contains(1L));
        assertTrue(result.contains(2L));
    }

    @Test
    void shouldUpdateHeartbeatsForAllActiveConsumers() {

        Consumer consumerB = new Consumer("consumer-B", topic);
        consumerB.setId(2L);

        when(consumerRepository.findByStatus(ConsumerStatus.ACTIVE))
                .thenReturn(List.of(consumer, consumerB));

        consumerService.sendHeartbeatsForAllConsumers();

        assertNotNull(consumer.getLastHeartbeat());
        assertNotNull(consumerB.getLastHeartbeat());

        verify(consumerRepository).saveAll(List.of(consumer, consumerB));
     }

     @Test
     void shouldHandleNoActiveConsumersForHeartbeat() {

        when(consumerRepository.findByStatus(ConsumerStatus.ACTIVE))
                .thenReturn(List.of());

        assertDoesNotThrow(
                () -> consumerService.sendHeartbeatsForAllConsumers()
        );

        verify(consumerRepository).saveAll(List.of());
    }
    @Test
    void shouldReturnGroupsWithActiveUnassignedConsumers() {

        when(consumerRepository.findByStatus(ConsumerStatus.ACTIVE))
                .thenReturn(List.of(consumer));

        when(consumerPartitionAssignmentRepository.existsByConsumerId(1L))
                .thenReturn(false);

        List<Long> result =
                consumerService.getGroupsWithActiveUnassignedConsumers();

        assertEquals(List.of(1L), result);
    }

    @Test
    void shouldExcludeConsumersWhoAlreadyHaveAssignments() {

        when(consumerRepository.findByStatus(ConsumerStatus.ACTIVE))
                .thenReturn(List.of(consumer));

        when(consumerPartitionAssignmentRepository.existsByConsumerId(1L))
                .thenReturn(true);

        List<Long> result =
                consumerService.getGroupsWithActiveUnassignedConsumers();

        assertTrue(result.isEmpty());
    }
}

/*
| # | Test case | Expected result |
|---|---|---|
| 1 | Consumer doesn't exist | Exception |
| 2 | Inactive consumer | Exception |
| 3 | No partition assignments | Empty list |
| 4 | First-time message delivery | New attempt created |
| 5 | Processing with valid lease | No redelivery |
| 6 | Processing with expired lease | Redelivery |
| 7 | ACKED message | Skip |
| 8 | FAILED message | Skip |
| 9 | RETRYING message | Skip |
| 10 | READY_FOR_RETRY message | Redeliver |
| 11 | Stale assignment generation | Skip |
| 12 | Message unavailable | Empty result |
| 13 | Consumer group missing | Exception |
| 14 | Multiple assigned partitions | Fetch from both |
*/