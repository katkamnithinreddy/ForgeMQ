package com.forgeMQ.forgeMQ.Service;

import static org.junit.jupiter.api.Assertions.*;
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

import com.forgeMQ.forgeMQ.DTOs.PartitionResponseDTO;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;

@ExtendWith(MockitoExtension.class)
class PartitionServiceTest {

    @Mock
    private PartitionRepository partitionRepository;

    @Mock
    private TopicRepository topicRepository;

    @InjectMocks
    private PartitionService partitionService;

    private Topic topic;
    private Partition partition;

    @BeforeEach
    void setUp() {

        topic = new Topic();
        topic.setId(1L);
        topic.setName("orders");

        partition = new Partition();
        partition.setId(101L);
        partition.setTopic(topic);
        partition.setPartitionNumber(0);
        partition.setPartitionOffset(0L);
    }

    // 1. Successfully create partition
    @Test
    void shouldCreatePartitionSuccessfully() {

        when(topicRepository.findById(1L))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.existsByTopicIdAndPartitionNumber(1L, 0))
                .thenReturn(false);

        when(partitionRepository.save(any(Partition.class)))
                .thenReturn(partition);

        PartitionResponseDTO result =
                partitionService.createPartition(1L, 0);

        assertNotNull(result);
        assertEquals(101L, result.getId());
        assertEquals(1L, result.getTopicId());
        assertEquals(0, result.getPartitionNumber());

        verify(partitionRepository).save(any(Partition.class));
    }

    // 2. Topic does not exist
    @Test
    void shouldThrowExceptionWhenTopicDoesNotExist() {

        when(topicRepository.findById(1L))
                .thenReturn(Optional.empty());

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> partitionService.createPartition(1L, 0)
        );

        assertEquals(
                "Topic with id 1 not found",
                exception.getMessage()
        );

        verify(partitionRepository, never()).save(any());
    }

    // 3. Prevent duplicate partition
    @Test
    void shouldThrowExceptionWhenPartitionAlreadyExists() {

        when(topicRepository.findById(1L))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.existsByTopicIdAndPartitionNumber(1L, 0))
                .thenReturn(true);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> partitionService.createPartition(1L, 0)
        );

        assertEquals(
                "Partition with the same topicId and partitionNumber already exists",
                exception.getMessage()
        );

        verify(partitionRepository, never()).save(any());
    }

    // 4. Verify saved partition details
    @Test
    void shouldSavePartitionWithCorrectDetails() {

        when(topicRepository.findById(1L))
                .thenReturn(Optional.of(topic));

        when(partitionRepository.existsByTopicIdAndPartitionNumber(1L, 2))
                .thenReturn(false);

        when(partitionRepository.save(any(Partition.class)))
                .thenAnswer(invocation -> {
                    Partition savedPartition = invocation.getArgument(0);
                    savedPartition.setId(102L);
                    return savedPartition;
                });

        PartitionResponseDTO result =
                partitionService.createPartition(1L, 2);

        ArgumentCaptor<Partition> captor =
                ArgumentCaptor.forClass(Partition.class);

        verify(partitionRepository).save(captor.capture());

        Partition savedPartition = captor.getValue();

        assertEquals(topic, savedPartition.getTopic());
        assertEquals(2, savedPartition.getPartitionNumber());
        assertEquals(0L, savedPartition.getPartitionOffset());

        assertEquals(102L, result.getId());
        assertEquals(1L, result.getTopicId());
        assertEquals(2, result.getPartitionNumber());
    }

    // 5. Retrieve all partitions
    @Test
    void shouldReturnAllPartitions() {

        Partition partition2 = new Partition();
        partition2.setId(102L);
        partition2.setTopic(topic);
        partition2.setPartitionNumber(1);
        partition2.setPartitionOffset(0L);

        when(partitionRepository.findAll())
                .thenReturn(List.of(partition, partition2));

        List<PartitionResponseDTO> result =
                partitionService.getAllPartitions();

        assertEquals(2, result.size());

        assertEquals(101L, result.get(0).getId());
        assertEquals(1L, result.get(0).getTopicId());
        assertEquals(0, result.get(0).getPartitionNumber());

        assertEquals(102L, result.get(1).getId());
        assertEquals(1L, result.get(1).getTopicId());
        assertEquals(1, result.get(1).getPartitionNumber());

        verify(partitionRepository).findAll();
    }

    // 6. Return empty list when no partitions exist
    @Test
    void shouldReturnEmptyListWhenNoPartitionsExist() {

        when(partitionRepository.findAll())
                .thenReturn(List.of());

        List<PartitionResponseDTO> result =
                partitionService.getAllPartitions();

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // 7. Retrieve partitions by topic ID
    @Test
    void shouldReturnPartitionsByTopicId() {

        Partition partition2 = new Partition();
        partition2.setId(102L);
        partition2.setTopic(topic);
        partition2.setPartitionNumber(1);

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(List.of(partition, partition2));

        List<PartitionResponseDTO> result =
                partitionService.getPartitionsByTopicId(1L);

        assertEquals(2, result.size());

        assertEquals(101L, result.get(0).getId());
        assertEquals(102L, result.get(1).getId());

        assertEquals(0, result.get(0).getPartitionNumber());
        assertEquals(1, result.get(1).getPartitionNumber());

        verify(partitionRepository).findByTopicId(1L);
    }

    // 8. Return empty list when topic has no partitions
    @Test
    void shouldReturnEmptyListWhenTopicHasNoPartitions() {

        when(partitionRepository.findByTopicId(1L))
                .thenReturn(List.of());

        List<PartitionResponseDTO> result =
                partitionService.getPartitionsByTopicId(1L);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }
}