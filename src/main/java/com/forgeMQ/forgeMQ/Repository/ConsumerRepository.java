package com.forgeMQ.forgeMQ.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import com.forgeMQ.forgeMQ.Entity.Consumer;
import com.forgeMQ.forgeMQ.Entity.ConsumerStatus;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;



public interface ConsumerRepository extends JpaRepository<Consumer,Long> {

    boolean existsByName(String name);

    Optional<Consumer> findByName(String name);

    List<Consumer> findByTopicName(String topicname);
    List<Consumer> findByStatusAndLastHeartbeatBefore(
        ConsumerStatus status,
        LocalDateTime time
    );

    List<Consumer> findByConsumerGroupAndStatus(ConsumerGroup consumerGroup, ConsumerStatus status);

    List<Consumer> findByStatus(ConsumerStatus status);
    
}
