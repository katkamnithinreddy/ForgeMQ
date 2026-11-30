package com.forgeMQ.forgeMQ.Repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.forgeMQ.forgeMQ.Entity.DeadLetterQueue;

public interface DeadLetterQueueRepository extends JpaRepository<DeadLetterQueue,Long> {

        boolean existsByConsumer_ConsumerGroup_IdAndMessage_Id(
                Long consumerGroupId,
                Long messageId
        );
            
}
