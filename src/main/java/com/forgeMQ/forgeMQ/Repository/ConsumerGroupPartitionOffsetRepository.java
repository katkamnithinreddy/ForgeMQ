package com.forgeMQ.forgeMQ.Repository;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupPartitionOffset;
import com.forgeMQ.forgeMQ.Entity.Partition;

import jakarta.persistence.LockModeType;


public interface ConsumerGroupPartitionOffsetRepository extends JpaRepository<ConsumerGroupPartitionOffset, Long> {
    Optional<ConsumerGroupPartitionOffset>
    findByConsumerGroupAndPartition(
        ConsumerGroup consumerGroup,
        Partition partition
    );

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
        SELECT o
        FROM ConsumerGroupPartitionOffset  o
        WHERE o.consumerGroup = :group
          AND o.partition = :partition
    """)
    Optional<ConsumerGroupPartitionOffset>
    findForUpdate(
        @Param("group") ConsumerGroup consumerGroup,
        @Param("partition") Partition partition
    );
}
