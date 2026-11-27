package com.forgeMQ.forgeMQ.Repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import com.forgeMQ.forgeMQ.Entity.ConsumerPartitionAssignment;

public interface ConsumerPartitionAssignmentRepository extends JpaRepository<ConsumerPartitionAssignment, Long> {
    boolean existsByConsumerIdAndPartitionId(Long consumerId, Long partitionId);
    Optional<ConsumerPartitionAssignment> findByConsumerIdAndPartitionId(Long consumerId, Long partitionId);
    List<ConsumerPartitionAssignment> findByConsumerId(Long consumerId);
    Optional<ConsumerPartitionAssignment> findByConsumerGroupId(Long consumerGroupId);
    boolean existsByConsumerGroupIdAndPartitionId(Long consumerGroupId, Long partitionId);
    Optional<ConsumerPartitionAssignment> findByConsumerGroupIdAndPartitionId(Long consumerGroupId, Long partitionId);

    void deleteByConsumerGroupId(Long consumerGroupId);
    boolean existsByConsumerId(Long consumerId);
}

