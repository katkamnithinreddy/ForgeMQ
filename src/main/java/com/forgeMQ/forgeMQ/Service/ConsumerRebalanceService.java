package com.forgeMQ.forgeMQ.Service;

import java.util.Comparator;
import java.util.List;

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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class ConsumerRebalanceService {

        private final static Logger log = LoggerFactory.getLogger(ConsumerRebalanceService.class);

        private final ConsumerGroupRepository consumerGroupRepository;
        private final ConsumerRepository consumerRepository;
        private final PartitionRepository partitionRepository;
        private final ConsumerPartitionAssignmentRepository assignmentRepository;
        private final ConsumerGroupTopicRepository consumerGroupTopicRepository;
        public ConsumerRebalanceService(
                ConsumerGroupRepository consumerGroupRepository,
                ConsumerRepository consumerRepository,
                PartitionRepository partitionRepository,
                ConsumerPartitionAssignmentRepository consumerPartitionAssignmentRepository,
                ConsumerGroupTopicRepository consumerGroupTopicRepository) {
            this.consumerGroupRepository = consumerGroupRepository;
            this.consumerRepository = consumerRepository;
            this.partitionRepository = partitionRepository;
            this.assignmentRepository = consumerPartitionAssignmentRepository;
            this.consumerGroupTopicRepository = consumerGroupTopicRepository;
        }

        @Transactional
        public void rebalance(Long groupId) {

                System.out.println("Rebalance started for group: " + groupId);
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
                consumers.sort(
                        Comparator.comparing(Consumer::getId)
                );
                System.out.println("Active consumers: " + consumers.size());
                // 3. Get subscribed topic
                ConsumerGroupTopic subscription =
                        consumerGroupTopicRepository.findByConsumerGroup(group);

                // 4. Get all partitions
                List<Partition> partitions =
                        partitionRepository.findByTopicId(
                                subscription.getTopic().getId()
                        );
                
                System.out.println("Total partitions: " + partitions.size());
                
                partitions.sort(
                        Comparator.comparing(Partition::getId)
                );

                // 5. Increment generation
                Long newGeneration = group.getGeneration() + 1;
                group.setGeneration(newGeneration);

                // 6. Delete old assignments
                assignmentRepository.deleteByConsumerGroupId(groupId);

                // 7. Handle no active consumers
                if (consumers.isEmpty()) {

                        group.setStatus(ConsumerGroupStatus.STABLE);
                        return;
                }

                // 8. Redistribute partitions
                for (int i = 0; i < partitions.size(); i++) {

                        Partition partition = partitions.get(i);

                        Consumer consumer =
                                consumers.get(i % consumers.size());

                        ConsumerPartitionAssignment assignment =
                                new ConsumerPartitionAssignment();

                        assignment.setConsumerGroup(group);
                        assignment.setConsumer(consumer);
                        assignment.setPartition(partition);
                        assignment.setGeneration(newGeneration);

                        assignmentRepository.save(assignment);
                }

                // 9. Mark group stable
                group.setStatus(ConsumerGroupStatus.STABLE);

                log.info(
                        "Consumer group rebalanced. groupId={}, generation={}",
                        groupId,
                        newGeneration
                );
        }
}