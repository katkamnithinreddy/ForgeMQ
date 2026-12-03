package com.forgeMQ.forgeMQ.Entity;

import java.time.LocalDateTime;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

@Entity 
@Table (name = "consumer_message_attempts",uniqueConstraints = {@UniqueConstraint(columnNames = {"consumer_group_id", "message_id"})})
public class ConsumerMessageAttempt {
    @Id 
    @GeneratedValue(strategy = jakarta.persistence.GenerationType.IDENTITY)
    private Long id;
    @ManyToOne 
    @JoinColumn (name = "consumer_id", nullable = false)
    Consumer consumer;
    @ManyToOne
    @JoinColumn (name = "consumer_group_id", nullable = false)
    ConsumerGroup consumerGroup;
    @ManyToOne 
    @JoinColumn (name = "message_id", nullable = false)
    Message message;
    @Enumerated (jakarta.persistence.EnumType.STRING)
    @Column ( nullable = false)
    private ProcessingStatus status; 
    private int retryCount; 
    @Column(nullable = false )
    private LocalDateTime deliveredAt;
    private LocalDateTime nextRetryAt;
    private LocalDateTime acknowledgedAt;
    private String lastErrorMessage;
    @Column(name = "lease_until")
    private LocalDateTime leaseUntil;

    @Column(name = "assignment_generation")
    private Long assignmentGeneration;

    public ConsumerMessageAttempt() {
    }
    public ConsumerMessageAttempt(Consumer consumer,ConsumerGroup consumerGroup, Message message) {
        this.consumer = consumer;
        this.consumerGroup = consumerGroup;
        this.message = message;
        this.status = ProcessingStatus.PROCESSING;
        this.retryCount = 0;
        this.deliveredAt = LocalDateTime.now();
        this.acknowledgedAt = null;
        this.lastErrorMessage = null;
    }

    public Long getId() {
        return id;
    }
    public Consumer getConsumer() {
        return consumer;
    }
    public void setConsumer(Consumer consumer) {
        this.consumer = consumer;
    }
    public ConsumerGroup getConsumerGroup() {
        return consumerGroup;
    }
    public void setConsumerGroup(ConsumerGroup consumerGroup) {
        this.consumerGroup = consumerGroup;
    }
    
    public Message getMessage() {
        return message;
    }
    public void setMessage(Message message) {
        this.message = message;
    }
    public ProcessingStatus getStatus() {
        return status;
    }
    public void setStatus(ProcessingStatus status) {
        this.status = status;
    }
    public int getRetryCount() {
        return retryCount;
    }
    public void setRetryCount(int retryCount) {
        this.retryCount = retryCount;
    }
    public void incrementRetryCount() {
        this.retryCount++;
    }
    public LocalDateTime getDeliveredAt() {
        return deliveredAt;
    }
    public void setDeliveredAt(LocalDateTime deliveredAt) {
        this.deliveredAt = deliveredAt;
    }
    public LocalDateTime getNextRetryAt(){
        return nextRetryAt;
    }
    public void setNextRetryAt(LocalDateTime nextRetryAt){
        this.nextRetryAt=nextRetryAt;
    }
    public LocalDateTime getAcknowledgedAt() {
        return acknowledgedAt;
    }
    public void setAcknowledgedAt(LocalDateTime acknowledgedAt) {
        this.acknowledgedAt = acknowledgedAt;
    }
    public String getLastErrorMessage() {
        return lastErrorMessage;
    }
    public void setLastErrorMessage(String lastErrorMessage) {
        this.lastErrorMessage = lastErrorMessage;
    }
    public LocalDateTime getLeaseUntil() {  
        return leaseUntil;
    }   
    public void setLeaseUntil(LocalDateTime leaseUntil) {  
        this.leaseUntil = leaseUntil;  
    }
    public Long getAssignmentGeneration() {
        return assignmentGeneration;
    }
    public void setAssignmentGeneration(Long assignmentGeneration) {
        this.assignmentGeneration = assignmentGeneration;
    }
    
}
