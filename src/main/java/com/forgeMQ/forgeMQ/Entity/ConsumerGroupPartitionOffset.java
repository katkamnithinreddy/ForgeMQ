package com.forgeMQ.forgeMQ.Entity;

import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Column;
import java.time.LocalDateTime;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;


@Entity
@Table(name = "consumer_group_partition_offsets",uniqueConstraints = {
    @jakarta.persistence.UniqueConstraint(columnNames = {"consumer_group_id", "partition_id"})
})
public class ConsumerGroupPartitionOffset {
    @Id 
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long Id;
    @ManyToOne(fetch = jakarta.persistence.FetchType.LAZY)
    @JoinColumn(name = "consumer_group_id", nullable = false)
    private ConsumerGroup consumerGroup;
    @ManyToOne(fetch = jakarta.persistence.FetchType.LAZY)
    @JoinColumn(name = "partition_id", nullable = false)
    private Partition partition;
    @Column(name = "committed_offset", nullable = false)
    private Long committedOffset;
    @Column(name = "last_updated", nullable = false)
    private LocalDateTime lastUpdated; 

    public ConsumerGroupPartitionOffset() {
    }
    public Long getId() {
        return Id;
    }
    public void setId(Long id) {
        Id = id;
    }
    public ConsumerGroup getConsumerGroup() {
        return consumerGroup;
    }
    public void setConsumerGroup(ConsumerGroup consumerGroup) {
        this.consumerGroup = consumerGroup;
    }
    public Partition getPartition() {
        return partition;
    }
    public void setPartition(Partition partition) {
        this.partition = partition;
    }
    public Long getCommittedOffset() {
        return committedOffset;
    }
    public void setCommittedOffset(Long committedOffset) {
        this.committedOffset = committedOffset;
    }
    public LocalDateTime getLastUpdated() {
        return lastUpdated;
    }
    public void setLastUpdated(LocalDateTime lastUpdated) {
        this.lastUpdated = lastUpdated;
    }


    
    
}
