package com.forgeMQ.forgeMQ.Service;

import java.time.LocalDateTime;

import org.springframework.stereotype.Service;

import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupPartitionOffset;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.ProcessingStatus;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupPartitionOffsetRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerMessageAttemptRepository;

import jakarta.transaction.Transactional;
@Service
public class ConsumerGroupPartitionOffsetService {
    private final ConsumerGroupPartitionOffsetRepository consumerGroupPartitionOffsetRepository;
    private final ConsumerMessageAttemptRepository consumerMessageAttemptRepository;

    public ConsumerGroupPartitionOffsetService(
            ConsumerGroupPartitionOffsetRepository consumerGroupPartitionOffsetRepository,
            ConsumerMessageAttemptRepository consumerMessageAttemptRepository) {
        this.consumerGroupPartitionOffsetRepository = consumerGroupPartitionOffsetRepository;
        this.consumerMessageAttemptRepository = consumerMessageAttemptRepository;
    }
    
    @Transactional 
    public ConsumerGroupPartitionOffset getOrCreateConsumerGroupPartitionOffset(ConsumerGroup consumerGroup, Partition partition) {
        ConsumerGroupPartitionOffset offset = consumerGroupPartitionOffsetRepository
            .findByConsumerGroupAndPartition(consumerGroup, partition)
            .orElse(null);
        if (offset == null) {
            offset = new ConsumerGroupPartitionOffset();
            offset.setConsumerGroup(consumerGroup);
            offset.setPartition(partition);
            offset.setCommittedOffset(-1L); // Initialize with 0 or any default value
            offset.setLastUpdated(LocalDateTime.now());
            consumerGroupPartitionOffsetRepository.save(offset);
        }
        return offset;
    }
    public void commitOffset(ConsumerGroup consumerGroup, Partition partition, Long newOffset) {
        ConsumerGroupPartitionOffset offset = getOrCreateConsumerGroupPartitionOffset(consumerGroup, partition);
        offset.setCommittedOffset(newOffset);
        offset.setLastUpdated(LocalDateTime.now());
        consumerGroupPartitionOffsetRepository.save(offset);
    }

    @Transactional
    public void advanceCommittedOffset(
        ConsumerGroup group,
        Partition partition) {

        // 1. Lock group-partition offset
        ConsumerGroupPartitionOffset offset =
            consumerGroupPartitionOffsetRepository.findForUpdate(group, partition)
                    .orElseThrow(() ->
                        new RuntimeException("Offset not found"));

        Long currentOffset = offset.getCommittedOffset();

        // 2. Find the next contiguous ACKED offset
        while (true) {
            Long nextOffset = currentOffset + 1;
            boolean acknowledged =
                consumerMessageAttemptRepository.existsAckedAttempt(
                    group,
                    partition,
                    nextOffset,
                    ProcessingStatus.ACKED
                );
            if (!acknowledged) {
                break;
            }
        currentOffset = nextOffset;
    }

    // 3. Update committed offset
    offset.setCommittedOffset(currentOffset);
    offset.setLastUpdated(LocalDateTime.now());

    consumerGroupPartitionOffsetRepository.save(offset);
    }
}
