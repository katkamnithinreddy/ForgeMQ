package com.forgeMQ.forgeMQ.Service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;

import com.forgeMQ.forgeMQ.DTOs.PublishMessageRequestDTO;
import com.forgeMQ.forgeMQ.Entity.Message;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.MessageRepository;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;

class MessageServiceTest {

    @Mock
    private MessageRepository messageRepository;
    @Mock
    private TopicRepository topicRepository;
    @Mock
    private PartitionRepository partitionRepository;

    @InjectMocks
    private MessageService messageService;

    private Topic topic;

    private Partition partition1;
    private Partition partition2;

    @BeforeEach
    void setUp() {

        topic = new Topic();
        topic.setId(1L);
        topic.setName("orders");

        partition1 = new Partition();
        partition1.setId(101L);
        partition1.setPartitionNumber(0);

        partition2 = new Partition();
        partition2.setId(102L);
        partition2.setPartitionNumber(1);
    }

    // TEST 1: Successful message publishing

    @Test
    void shouldPublishMessageSuccessfully() {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload("Order Created");

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(new ArrayList<>(
                        List.of(partition1, partition2)));

        when(partitionRepository.findByIdForUpdate(101L))
                .thenReturn(Optional.of(partition1));

        when(messageRepository.findMaxPartitionOffset(101L))
                .thenReturn(-1L);

        when(messageRepository.save(any(Message.class)))
                .thenAnswer(invocation -> {

                    Message message = invocation.getArgument(0);
                    message.setId(1L);

                    return message;
                });

        Message result = messageService.publishMessage("orders", request);

        assertNotNull(result);
        assertEquals(1L, result.getId());
        assertEquals("Order Created", result.getPayload());
        assertEquals(0L, result.getPartitionOffset());
        assertEquals(101L, result.getPartition().getId());

        verify(messageRepository).save(any(Message.class));
    }

    // TEST 2: Topic does not exist

    @Test
    void shouldThrowExceptionWhenTopicDoesNotExist() {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload("Order Created");

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> messageService.publishMessage("orders", request)
        );

        assertEquals(
                "Topic with name orders not found",
                exception.getMessage()
        );

        verify(partitionRepository, never()).findByTopicId(anyLong());
        verify(messageRepository, never()).save(any());
    }

    // TEST 3: No partitions available

    @Test
    void shouldThrowExceptionWhenNoPartitionsExist() {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload("Order Created");

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(new ArrayList<>());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> messageService.publishMessage("orders", request)
        );

        assertEquals(
                "No partitions found for topic with name orders",
                exception.getMessage()
        );

        verify(messageRepository, never()).save(any());
    }

    // TEST 4: Partition selected using message key

    @Test
    void shouldSelectPartitionUsingMessageKey() {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload("Order Created");
        request.setMessageKey("customer-101");

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(new ArrayList<>(
                        List.of(partition1, partition2)));

        int expectedIndex = Math.floorMod(
                "customer-101".hashCode(), 2);

        Partition expectedPartition =
                expectedIndex == 0 ? partition1 : partition2;

        when(partitionRepository.findByIdForUpdate(
                expectedPartition.getId()))
                .thenReturn(Optional.of(expectedPartition));

        when(messageRepository.findMaxPartitionOffset(
                expectedPartition.getId()))
                .thenReturn(5L);

        when(messageRepository.save(any(Message.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        Message result = messageService.publishMessage("orders", request);

        assertEquals(
                expectedPartition.getId(),
                result.getPartition().getId()
        );

        assertEquals(6L, result.getPartitionOffset());

        verify(partitionRepository)
                .findByIdForUpdate(expectedPartition.getId());
    }

    // TEST 5: Empty message key selects first partition

    @Test
    void shouldSelectFirstPartitionWhenMessageKeyIsEmpty() {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload("Order Created");
        request.setMessageKey("");

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(new ArrayList<>(
                        List.of(partition2, partition1)));

        when(partitionRepository.findByIdForUpdate(101L))
                .thenReturn(Optional.of(partition1));

        when(messageRepository.findMaxPartitionOffset(101L))
                .thenReturn(0L);

        when(messageRepository.save(any(Message.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        Message result = messageService.publishMessage("orders", request);

        assertEquals(101L, result.getPartition().getId());
        assertEquals(1L, result.getPartitionOffset());
    }

    // TEST 6: Partition lock fails

    @Test
    void shouldThrowExceptionWhenPartitionLockFails() {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload("Order Created");

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(new ArrayList<>(
                        List.of(partition1)));

        when(partitionRepository.findByIdForUpdate(101L))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> messageService.publishMessage("orders", request)
        );

        assertEquals(
                "Partition with id 101 not found",
                exception.getMessage()
        );

        verify(messageRepository, never()).save(any());
    }

    // TEST 7: Get messages by topic

    @Test
    void shouldReturnMessagesByTopic() {

        Message message1 = new Message(topic, "Order Created");
        Message message2 = new Message(topic, "Order Updated");

        List<Message> messages = List.of(message1, message2);

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(messageRepository.findAllByTopic(topic))
                .thenReturn(messages);

        List<Message> result =
                messageService.getMessagesByTopic("orders");

        assertEquals(2, result.size());
        assertEquals("Order Created", result.get(0).getPayload());
        assertEquals("Order Updated", result.get(1).getPayload());

        verify(messageRepository).findAllByTopic(topic);
    }

    // TEST 8: Get messages when topic does not exist

    @Test
    void shouldThrowExceptionWhenGettingMessagesForInvalidTopic() {

        when(topicRepository.findByName("unknown"))
                .thenReturn(Optional.empty());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> messageService.getMessagesByTopic("unknown")
        );

        assertEquals(
                "Topic with name unknown not found",
                exception.getMessage()
        );
        verify(messageRepository, never()).findAllByTopic(any());
   }

   //Select first partition when message key is null
   @Test
   void shouldSelectFirstPartitionWhenMessageKeyIsNull() {

        PublishMessageRequestDTO request = new PublishMessageRequestDTO();
        request.setPayload("Order Created");
        request.setMessageKey(null);

        when(topicRepository.findByName("orders"))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(new ArrayList<>(List.of(partition2, partition1)));

        when(partitionRepository.findByIdForUpdate(101L))
                .thenReturn(Optional.of(partition1));

        when(messageRepository.findMaxPartitionOffset(101L))
                .thenReturn(-1L);

        when(messageRepository.save(any(Message.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        Message result = messageService.publishMessage("orders", request);

        assertEquals(101L, result.getPartition().getId());
        assertEquals(0L, result.getPartitionOffset());
    }

    //Offsets increment correctly
        @Test
        void shouldIncrementPartitionOffset() {

                PublishMessageRequestDTO request = new PublishMessageRequestDTO();
                request.setPayload("Order Updated");

                when(topicRepository.findByName("orders"))
                        .thenReturn(Optional.of(topic));

                when(partitionRepository.findByTopicId(1L))
                        .thenReturn(new ArrayList<>(List.of(partition1)));

                when(partitionRepository.findByIdForUpdate(101L))
                        .thenReturn(Optional.of(partition1));

                when(messageRepository.findMaxPartitionOffset(101L))
                        .thenReturn(25L);

                when(messageRepository.save(any(Message.class)))
                        .thenAnswer(invocation -> invocation.getArgument(0));

                Message result = messageService.publishMessage("orders", request);

                assertEquals(26L, result.getPartitionOffset());
        }

        //Repository Save Failure
        @Test
        void shouldPropagateExceptionWhenMessageSaveFails() {

                PublishMessageRequestDTO request = new PublishMessageRequestDTO();
                request.setPayload("Order Created");

                when(topicRepository.findByName("orders"))
                        .thenReturn(Optional.of(topic));

                when(partitionRepository.findByTopicId(1L))
                        .thenReturn(new ArrayList<>(List.of(partition1)));

                when(partitionRepository.findByIdForUpdate(101L))
                        .thenReturn(Optional.of(partition1));

                when(messageRepository.findMaxPartitionOffset(101L))
                        .thenReturn(-1L);

                when(messageRepository.save(any(Message.class)))
                        .thenThrow(new RuntimeException("Database error"));

                RuntimeException exception = assertThrows(
                        RuntimeException.class,
                        () -> messageService.publishMessage("orders", request)
                );

                assertEquals("Database error", exception.getMessage());
        }

        //Empty Message List 
        @Test
        void shouldReturnEmptyListWhenTopicHasNoMessages() {

                when(topicRepository.findByName("orders"))
                        .thenReturn(Optional.of(topic));

                when(messageRepository.findAllByTopic(topic))
                        .thenReturn(List.of());

                List<Message> result =
                        messageService.getMessagesByTopic("orders");

                assertNotNull(result);
                assertTrue(result.isEmpty());
        }
}
/*| Test | Expected behavior 

** Successful publishing 
** Topic doesn't exist 
** No partitions 
** Message-key partition selection 
** Empty key selects first partition 
** Partition lock fails 
** Retrieve messages 
** Invalid topic retrieval 
** Null message key 
** Offset increments 
** Database save failure 
** Empty message list */