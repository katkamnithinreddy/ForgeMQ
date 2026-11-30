package com.forgeMQ.forgeMQ.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerMessageAttempt;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.ProcessingStatus;

import jakarta.persistence.LockModeType;

public interface ConsumerMessageAttemptRepository extends JpaRepository<ConsumerMessageAttempt,Long> {
    Optional<ConsumerMessageAttempt> findByConsumerIdAndMessageId(Long consumerId, Long messageId);

    List<ConsumerMessageAttempt> findByStatusAndNextRetryAtLessThanEqual(ProcessingStatus retrying, LocalDateTime now);

    Optional<ConsumerMessageAttempt> findByConsumerGroupIdAndMessagePartitionIdAndMessagePartitionOffset(
        Long consumerGroupId,
        Long partitionId,
        Long partitionOffset
    );

    @Query("""
        SELECT COUNT(a) > 0
        FROM ConsumerMessageAttempt a
        WHERE a.consumer.consumerGroup = :group
          AND a.message.partition = :partition
          AND a.message.partitionOffset = :offset
          AND a.status = :status
    """)
    boolean existsAckedAttempt(
        @Param("group") ConsumerGroup group,
        @Param("partition") Partition partition,
        @Param("offset") Long offset,
        @Param("status") ProcessingStatus status
    );

    @Query("""
    SELECT a FROM ConsumerMessageAttempt a
    WHERE a.status = :status
    AND a.leaseUntil <= :now
    """)
    List<ConsumerMessageAttempt> findExpiredLeases(
        @Param("status") ProcessingStatus status,
        @Param("now") LocalDateTime now
    );

    @Query(value = """
    SELECT *
    FROM consumer_message_attempts
    WHERE consumer_id = :consumerId
      AND message_id = :messageId
    FOR UPDATE
    """, nativeQuery = true)
    Optional<ConsumerMessageAttempt> findAttemptForUpdate(
            @Param("consumerId") Long consumerId,
            @Param("messageId") Long messageId
    );

   
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
    SELECT a FROM ConsumerMessageAttempt a
    WHERE a.consumerGroup.id = :groupId
      AND a.message.id = :messageId
    """)
    Optional<ConsumerMessageAttempt> findByGroupAndMessageForUpdate(
            @Param("groupId") Long groupId,
            @Param("messageId") Long messageId
    );

    Optional<ConsumerMessageAttempt> findByConsumerGroupIdAndMessageId(
        Long groupId, Long messageId
);
}
