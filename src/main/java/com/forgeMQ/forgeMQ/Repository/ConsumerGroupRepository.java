package com.forgeMQ.forgeMQ.Repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;

import jakarta.persistence.LockModeType;

public interface ConsumerGroupRepository extends JpaRepository<ConsumerGroup,Long> {
    Optional<ConsumerGroup> findByNames(String names);
    
    boolean existsByNames(String names);
    
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT cg FROM ConsumerGroup cg WHERE cg.id = :id")
    Optional<ConsumerGroup> findByIdForUpdate(@Param("id") Long id);
}
