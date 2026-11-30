package com.forgeMQ.forgeMQ.Repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.forgeMQ.forgeMQ.Entity.Message;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.Topic;
import java.util.Optional;

public interface MessageRepository extends JpaRepository<Message, Long> {

    List<Message> findAllByTopic(Topic topic);
    List<Message> findByIdGreaterThan(Long id);
    @Query("SELECT m FROM Message m WHERE m.topic = :topic AND m.id > :offset")
    List<Message> findByTopicAndIdGreaterThan(@Param("topic") Topic topic, @Param("offset") Long offset);
    List<Message> findByPartitionAndIdGreaterThanOrderByIdAsc(Partition partition, Long offset);

    List<Message>
    findTop100ByPartitionAndPartitionOffsetGreaterThanOrderByPartitionOffsetAsc(
        Partition partition,
        Long partitionOffset
    );
    List<Message>
    findByPartitionAndPartitionOffsetGreaterThanOrderByPartitionOffsetAsc(
        Partition partition,
        Long partitionOffset
    );

    Optional<Message> findByPartitionAndPartitionOffset(
        Partition partition,
        Long partitionOffset
    );

    @Query("""
    SELECT COALESCE(MAX(m.partitionOffset), -1)
    FROM Message m
    WHERE m.partition.id = :partitionId
    """)
    Long findMaxPartitionOffset(@Param("partitionId") Long partitionId);

    
    
}
