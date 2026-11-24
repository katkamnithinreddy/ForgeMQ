package com.forgeMQ.forgeMQ.Entity;

import java.time.LocalDateTime;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;

@Entity 
@Table (name = "consumers")
public class Consumer {

    @Id 
    @GeneratedValue(strategy = jakarta.persistence.GenerationType.IDENTITY)
    private Long id;
    @Column (nullable = false)
    private String name;
    @ManyToOne 
    @JoinColumn (name = "topic_id", nullable = false)
    private Topic topic;

    @ManyToOne 
    @JoinColumn (name = "consumer_group_id")
    private ConsumerGroup consumerGroup;
    @Column (nullable = false)
    private LocalDateTime createdAt;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ConsumerStatus status = ConsumerStatus.ACTIVE;

    private LocalDateTime lastHeartbeat;

    public Consumer() {
    }
    public Consumer(String name, Topic topic) {
        this.name = name;
        this.topic = topic;
        this.createdAt = LocalDateTime.now();
    }
    public Long getId() {
        return id;
    }
    public void setId(Long id) {
        this.id = id;
    }
    public String getName() {
        return name;
    }
    public void setName(String name) {
        this.name = name;
    }
    public Topic getTopic() {
        return topic;
    }
    public void setTopic(Topic topic) {
        this.topic = topic;
    }
    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }
    public LocalDateTime getCreatedAt() {
        return createdAt;
    }
    public ConsumerGroup getConsumerGroup() {
        return consumerGroup;
    }
    public void setConsumerGroup(ConsumerGroup consumerGroup) {
        this.consumerGroup = consumerGroup;
    }
    public ConsumerStatus getStatus() {
        return status;
    }
    public void setStatus(ConsumerStatus status) {
        this.status = status;
    }
    public LocalDateTime getLastHeartbeat() {
        return lastHeartbeat;
    }
    public void setLastHeartbeat(LocalDateTime lastHeartbeat) {
        this.lastHeartbeat = lastHeartbeat;
    }
    


}
