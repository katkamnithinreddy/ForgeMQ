package com.forgeMQ.forgeMQ.Repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.forgeMQ.forgeMQ.Entity.Partition;

import jakarta.persistence.LockModeType;

public interface PartitionRepository extends JpaRepository<Partition, Long> {
    boolean existsByTopicIdAndPartitionNumber(Long topicId, Integer partitionNumber);

    List<Partition> findByTopicId(Long topicId);

    List<Partition> findByTopicIdAndPartitionNumber(Long topicId, Integer partitionNumber);
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
        SELECT p
        FROM Partition p
        WHERE p.id = :partitionId
    """)
    Optional<Partition> findByIdForUpdate(
        @Param("partitionId") Long partitionId
    );
    
}
