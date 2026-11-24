package com.forgeMQ.forgeMQ.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.forgeMQ.forgeMQ.Entity.Consumer;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupStatus;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupTopic;
import com.forgeMQ.forgeMQ.Entity.ConsumerPartitionAssignment;
import com.forgeMQ.forgeMQ.Entity.ConsumerStatus;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupTopicRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerPartitionAssignmentRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerRepository;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;  

@Service
public class ConsumerRebalanceService {

    private final ConsumerGroupRepository consumerGroupRepository;
    private final ConsumerRepository consumerRepository;
    private final PartitionRepository partitionRepository;
    private final ConsumerGroupTopicRepository consumerGroupTopicRepository;
    private final ConsumerPartitionAssignmentRepository assignmentRepository;


    public ConsumerRebalanceService(
            ConsumerGroupRepository consumerGroupRepository,
            ConsumerRepository consumerRepository,
            PartitionRepository partitionRepository,
            ConsumerGroupTopicRepository consumerGroupTopicRepository,
            ConsumerPartitionAssignmentRepository assignmentRepository) {

        this.consumerGroupRepository = consumerGroupRepository;
        this.consumerRepository = consumerRepository;
        this.partitionRepository = partitionRepository;
        this.consumerGroupTopicRepository = consumerGroupTopicRepository;
        this.assignmentRepository = assignmentRepository;
    }

    @Transactional
    public void rebalance(Long groupId) {

        // 1. Lock consumer group
        ConsumerGroup group = consumerGroupRepository
                .findByIdForUpdate(groupId)
                .orElseThrow(() ->
                        new RuntimeException("Consumer group not found"));

        // 2. Get active consumers
        List<Consumer> consumers =
                consumerRepository.findByConsumerGroupAndStatus(
                        group,
                        ConsumerStatus.ACTIVE
                );

        // 3. Get all subscribed partitions
        ConsumerGroupTopic subscription =
                consumerGroupTopicRepository.findByConsumerGroup(group);

        List<Partition> partitions = new ArrayList<>();

        partitions.addAll(
                partitionRepository.findByTopicId(subscription.getTopic().getId())
        );

        partitions.sort(
                Comparator.comparing(Partition::getId)
        );

        // 4. Read existing assignments
        List<ConsumerPartitionAssignment> existing =
                assignmentRepository.findByConsumerGroupId(group.getId())
                        .map(List::of)
                        .orElseGet(List::of);

        // 5. If no active consumers, remove assignments
        if (consumers.isEmpty()) {

            assignmentRepository.deleteByConsumerGroupId(group.getId());

            group.setGeneration(group.getGeneration() + 1);
            group.setStatus(ConsumerGroupStatus.STABLE);

            return;
        }

        Set<Long> activeConsumerIds = consumers.stream()
                .map(Consumer::getId)
                .collect(Collectors.toSet());

        Set<Long> validPartitionIds = partitions.stream()
                .map(Partition::getId)
                .collect(Collectors.toSet());

        // 6. Preserve valid existing assignments
        Map<Long, Consumer> assignedPartitions = new HashMap<>();

        for (ConsumerPartitionAssignment assignment : existing) {

            Long partitionId = assignment.getPartition().getId();
            Long consumerId = assignment.getConsumer().getId();

            if (activeConsumerIds.contains(consumerId)
                    && validPartitionIds.contains(partitionId)) {

                assignedPartitions.put(partitionId,
                        assignment.getConsumer());
            }
        }

        // 7. Remove invalid assignments
        for (ConsumerPartitionAssignment assignment : existing) {

            Long partitionId = assignment.getPartition().getId();
            Long consumerId = assignment.getConsumer().getId();

            if (!activeConsumerIds.contains(consumerId)
                    || !validPartitionIds.contains(partitionId)) {

                assignmentRepository.delete(assignment);
            }
        }

        // 8. Assign currently unassigned partitions
        int consumerIndex = 0;

        for (Partition partition : partitions) {

            if (assignedPartitions.containsKey(partition.getId())) {
                continue;
            }

            Consumer consumer =
                    consumers.get(consumerIndex % consumers.size());

            ConsumerPartitionAssignment assignment =
                    new ConsumerPartitionAssignment();

            assignment.setConsumerGroup(group);
            assignment.setConsumer(consumer);
            assignment.setPartition(partition);

            assignmentRepository.save(assignment);

            consumerIndex++;
        }

        // 9. Increment generation
        group.setGeneration(group.getGeneration() + 1);

        group.setStatus(ConsumerGroupStatus.STABLE);
    }
}