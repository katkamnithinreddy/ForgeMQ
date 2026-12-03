package com.forgeMQ.forgeMQ.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.forgeMQ.forgeMQ.DTOs.AckRequestDTO;
import com.forgeMQ.forgeMQ.DTOs.ConsumerRequestDTO;
import com.forgeMQ.forgeMQ.DTOs.ConsumerResponseDTO;
import com.forgeMQ.forgeMQ.Entity.Consumer;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroup;
import com.forgeMQ.forgeMQ.Entity.ConsumerGroupPartitionOffset;
import com.forgeMQ.forgeMQ.Entity.ConsumerMessageAttempt;
import com.forgeMQ.forgeMQ.Entity.ConsumerPartitionAssignment;
import com.forgeMQ.forgeMQ.Entity.ConsumerStatus;
import com.forgeMQ.forgeMQ.Entity.DeadLetterQueue;
import com.forgeMQ.forgeMQ.Entity.Message;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.ProcessingStatus;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.ConsumerGroupRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerMessageAttemptRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerOffsetRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerPartitionAssignmentRepository;
import com.forgeMQ.forgeMQ.Repository.ConsumerRepository;
import com.forgeMQ.forgeMQ.Repository.DeadLetterQueueRepository;
import com.forgeMQ.forgeMQ.Repository.MessageRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;


@Service 
public class ConsumerService {

    private static final int MAX_RETRIES=5;
    private static final long MAX_DELAY_SECONDS=60;

    private static final Logger log= LoggerFactory.getLogger(ConsumerService.class);
    private final ConsumerRepository consumerRepository;
    private final TopicRepository topicReposityory;
    private final ConsumerGroupRepository consumerGroupRepository;
    private final MessageRepository messageRepository;
    private final ConsumerMessageAttemptRepository consumerMessageAttemptRepository;
    private final DeadLetterQueueRepository deadLetterQueueRepository;
    private final ConsumerGroupPartitionOffsetService consumerGroupPartitionOffsetService;
    private final ConsumerPartitionAssignmentRepository consumerPartitionAssignmentRepository;
    private final ConsumerRebalanceService consumerRebalanceService;
    public ConsumerService(ConsumerRepository consumerRepository, TopicRepository topicRepository,
         ConsumerGroupRepository consumerGroupRepository, ConsumerOffsetRepository consumerOffsetRepository, 
         MessageRepository messageRepository, ConsumerMessageAttemptRepository consumerMessageAttemptRepository,
          DeadLetterQueueRepository deadLetterQueueRepository, ConsumerGroupPartitionOffsetService consumerGroupPartitionOffsetService, 
        ConsumerPartitionAssignmentRepository consumerPartitionAssignmentRepository,
        ConsumerRebalanceService consumerRebalanceService) {
        this.consumerRepository = consumerRepository;
        this.topicReposityory = topicRepository;
        this.consumerGroupRepository = consumerGroupRepository;
        this.messageRepository = messageRepository;
        this.consumerMessageAttemptRepository = consumerMessageAttemptRepository;
        this.deadLetterQueueRepository = deadLetterQueueRepository;
        this.consumerGroupPartitionOffsetService = consumerGroupPartitionOffsetService;
        this.consumerPartitionAssignmentRepository = consumerPartitionAssignmentRepository;
        this.consumerRebalanceService = consumerRebalanceService;
    }


    private LocalDateTime BackOffDelay(int retryCount){
        long delaySeconds=(long) Math.pow(2,retryCount);
        delaySeconds=Math.min(delaySeconds,MAX_DELAY_SECONDS);
        return LocalDateTime.now().plusSeconds(delaySeconds);
    }

    public ConsumerResponseDTO createConsumer(ConsumerRequestDTO consumerRequestDTO) {
        Optional<Topic> topicOptional = topicReposityory.findByName(consumerRequestDTO.getTopicname());
        Optional<ConsumerGroup> consumerGroupOptional = consumerGroupRepository.findByNames(consumerRequestDTO.getConsumerGroupName());
        if(!topicOptional.isPresent()){
            throw new RuntimeException("Topic not found with name: " + consumerRequestDTO.getTopicname());
        }
        if(!consumerGroupOptional.isPresent()){
            throw new RuntimeException("Consumer group not found with name: " + consumerRequestDTO.getConsumerGroupName());
        }
        Topic topic = topicOptional.get();
        ConsumerGroup consumerGroup = consumerGroupOptional.get();
        Consumer consumer = new Consumer(
            consumerRequestDTO.getName(),
            topic);
        consumer.setConsumerGroup(consumerGroup);
        consumer.setLastHeartbeat(LocalDateTime.now());
        Consumer savedConsumer = consumerRepository.save(consumer);
        consumerRebalanceService.rebalance(savedConsumer.getConsumerGroup().getId());
        return new ConsumerResponseDTO(
            consumer.getId(),
            consumer.getName(),
            consumer.getTopic(),
            consumer.getCreatedAt().toString());
    }

    public List<ConsumerResponseDTO> getAllConsumers() {
        List<Consumer> consumers = consumerRepository.findAll();
        return consumers.stream()
                .map(consumer -> new ConsumerResponseDTO(
                        consumer.getId(),
                        consumer.getName(),
                        consumer.getTopic(),
                        consumer.getCreatedAt().toString()))
                .toList();
    }

    public List<ConsumerResponseDTO> getConsumersByTopicName(String topicname) {
        List<Consumer> consumers = consumerRepository.findByTopicName(topicname);
        return consumers.stream()
                .map(consumer -> new ConsumerResponseDTO(
                        consumer.getId(),
                        consumer.getName(),
                        consumer.getTopic(),
                        consumer.getCreatedAt().toString()))
                .toList();
    }
   
    @Transactional
    public List<Message> getMessagesForConsumer(Long consumerId) {

        // 1. Find consumer
        Consumer consumer = consumerRepository.findById(consumerId)
                .orElseThrow(() ->
                        new RuntimeException("Consumer not found with id: " + consumerId));

        // 2. Validate consumer status
        if (consumer.getStatus() != ConsumerStatus.ACTIVE) {
            throw new RuntimeException("Inactive consumer cannot fetch messages");
        }

        // 3. Lock consumer group
        ConsumerGroup consumerGroup = consumerGroupRepository
                .findByIdForUpdate(consumer.getConsumerGroup().getId())
                .orElseThrow(() ->
                        new RuntimeException("Consumer group not found"));

        List<Message> result = new ArrayList<>();

        LocalDateTime now = LocalDateTime.now();

        // 4. Find current partition assignments
        List<ConsumerPartitionAssignment> assignments =
                consumerPartitionAssignmentRepository.findByConsumerId(consumerId);
        if (assignments.isEmpty()) {
            return Collections.emptyList();
        }

        for (ConsumerPartitionAssignment assignment : assignments) {

            Partition partition = assignment.getPartition();

            // 5. Validate assignment generation
            if (!assignment.getGeneration().equals(consumerGroup.getGeneration())) {
                continue;
            }

            // 6. Get group partition offset
            ConsumerGroupPartitionOffset groupOffset =
                    consumerGroupPartitionOffsetService
                            .getOrCreateConsumerGroupPartitionOffset(
                                    consumerGroup,
                                    partition
                            );

            // 7. Calculate next expected offset
            Long nextExpectedOffset = groupOffset.getCommittedOffset() + 1;

            // 8. Retrieve only the next expected message
            Optional<Message> messageOptional =
                    messageRepository.findByPartitionAndPartitionOffset(
                            partition,
                            nextExpectedOffset
                    );

            if (messageOptional.isEmpty()) {
                continue;
            }

            Message message = messageOptional.get();

            // 9. Find existing processing attempt
            Optional<ConsumerMessageAttempt> attemptOptional =
                    consumerMessageAttemptRepository.findByConsumerGroupIdAndMessageId(
                            consumerGroup.getId(),
                            message.getId()
                    );

            // CASE 1: First delivery
            if (attemptOptional.isEmpty()) {

                ConsumerMessageAttempt newAttempt =
                        new ConsumerMessageAttempt(
                                consumer,
                                consumerGroup,
                                message
                        );

                newAttempt.setStatus(ProcessingStatus.PROCESSING);

                newAttempt.setAssignmentGeneration(
                        consumerGroup.getGeneration()
                );

                newAttempt.setLeaseUntil(now.plusSeconds(30));

                newAttempt.setDeliveredAt(now);

                consumerMessageAttemptRepository.save(newAttempt);

                result.add(message);

                continue;
            }

            ConsumerMessageAttempt attempt = attemptOptional.get();

            // CASE 2: Already acknowledged
            if (attempt.getStatus() == ProcessingStatus.ACKED) {
                continue;
            }

            // CASE 3: Permanently failed
            if (attempt.getStatus() == ProcessingStatus.FAILED) {
                continue;
            }

            // CASE 4: Retry delay is not completed
            if (attempt.getStatus() == ProcessingStatus.RETRYING) {
                continue;
            }

            // CASE 5: Message is ready for retry
            if (attempt.getStatus() == ProcessingStatus.READY_FOR_RETRY) {

                attempt.setConsumer(consumer);

                attempt.setStatus(ProcessingStatus.PROCESSING);

                attempt.setLeaseUntil(now.plusSeconds(30));

                attempt.setAssignmentGeneration(
                        consumerGroup.getGeneration()
                );

                attempt.setNextRetryAt(null);

                attempt.setDeliveredAt(now);

                consumerMessageAttemptRepository.save(attempt);

                result.add(message);

                continue;
            }

            // CASE 6: Message is already processing
            if (attempt.getStatus() == ProcessingStatus.PROCESSING) {

                // Lease is still valid: do not redeliver
                if (attempt.getLeaseUntil() != null &&
                        attempt.getLeaseUntil().isAfter(now)) {

                    continue;
                }

                // Lease expired: recover message
                attempt.setConsumer(consumer);

                attempt.setLeaseUntil(now.plusSeconds(30));

                attempt.setAssignmentGeneration(
                        consumerGroup.getGeneration()
                );

                attempt.setDeliveredAt(now);

                consumerMessageAttemptRepository.save(attempt);

                result.add(message);
            }
        }


        log.info(
            "Messages fetched for consumer. consumerId={},group_id={}, messageCount={}",
            consumerId,
            consumerGroup.getId(),
            result.size()
        );
        return result;
    }

    public void deleteConsumer(Long consumerId) {
        Consumer consumer = consumerRepository.findById(consumerId)
                .orElseThrow(() -> new RuntimeException("Consumer not found with id: " + consumerId));
        consumerRepository.delete(consumer);
    }

    @Transactional
    public void acknowledgeMessages(Long consumerId,AckRequestDTO ackRequestDTO) {
        Consumer consumer = consumerRepository.findById(consumerId)
                .orElseThrow(() -> new RuntimeException("Consumer not found with id: " + consumerId));
        Message message = messageRepository.findById(ackRequestDTO.getMessageId())
                .orElseThrow(() -> new RuntimeException("Message not found with id: " + ackRequestDTO.getMessageId()));

        if (!message.getTopic().equals(consumer.getTopic())) {
            throw new RuntimeException("Message with id: " + ackRequestDTO.getMessageId() + " does not belong to the topic of consumer with id: " + consumerId);
        }
        ConsumerGroup group = consumerGroupRepository
            .findByIdForUpdate(consumer.getConsumerGroup().getId())
            .orElseThrow(() ->
                    new RuntimeException("Consumer group not found"));

        // 1. Validate generation
        if (!group.getGeneration().equals(ackRequestDTO.getGeneration())) {
            throw new RuntimeException(
                    "Stale consumer generation. Please rejoin the group.");
        }

       
        // 2. Validate current partition assignment
        ConsumerPartitionAssignment assignment =
                consumerPartitionAssignmentRepository
                        .findByConsumerGroupIdAndPartitionId(
                                group.getId(),
                                message.getPartition().getId()
                        )
                        .orElseThrow(() ->
                                new RuntimeException("Partition is not assigned"));

        // 3. Validate assignment owner
        if (!assignment.getConsumer().getId().equals(consumerId)) {
            throw new RuntimeException(
                    "Consumer does not own this partition");
        }

        // 4. Validate assignment generation
        if (!assignment.getGeneration().equals(ackRequestDTO.getGeneration())) {
            throw new RuntimeException(
                    "Stale partition assignment");
        }
        //Return sucessfull if already message Acknowledged
        boolean isAlreadyAcknowledged = consumerMessageAttemptRepository
            .findByConsumerGroupIdAndMessageId(consumer.getConsumerGroup().getId(), message.getId())
            .map(attempt -> attempt.getStatus() == ProcessingStatus.ACKED)
            .orElse(false);
        if (isAlreadyAcknowledged) {
            return;
        }
        ConsumerGroupPartitionOffset consumerGroupPartitionOffset = consumerGroupPartitionOffsetService.getOrCreateConsumerGroupPartitionOffset(consumer.getConsumerGroup(), message.getPartition());
        if (message.getPartitionOffset() <= consumerGroupPartitionOffset.getCommittedOffset()) {
            throw new RuntimeException("Message with id: " + ackRequestDTO.getMessageId() + " has already been acknowledged by consumer group with id: " + consumer.getConsumerGroup().getId());
        }
        Optional<ConsumerMessageAttempt> attempt = consumerMessageAttemptRepository.findByConsumerGroupIdAndMessageId(consumer.getConsumerGroup().getId(), message.getId());
        if(attempt.isEmpty()){
            throw new RuntimeException("Consumer message attempt not found for consumer with id: " + consumerId + " and message with id: " + ackRequestDTO.getMessageId());
        }
        
        if (attempt.get().getStatus()==ProcessingStatus.ACKED){
            return;
        }
        if (attempt.get().getStatus()!=ProcessingStatus.DELIVERED && attempt.get().getStatus()!=ProcessingStatus.PROCESSING) {
            throw new RuntimeException("Message with id: " + ackRequestDTO.getMessageId() + " is not in a valid state to be acknowledged by consumer with id: " + consumerId);
        }
        attempt.get().setStatus(ProcessingStatus.ACKED);
        attempt.get().setLeaseUntil(null);
        attempt.get().setNextRetryAt(null);

        consumerMessageAttemptRepository.save(attempt.get());
        consumerGroupPartitionOffsetService.advanceCommittedOffset(
            consumer.getConsumerGroup(),
            message.getPartition()
        );
        log.info(
            "Message acknowledged. consumerId={}, messageId={}",
            consumerId,
            message.getId()
        );
    }

    public void negativeAcknowledgeMessages(Long consumerId, AckRequestDTO ackRequestDTO) {
        Consumer consumer = consumerRepository.findById(consumerId)
                .orElseThrow(() -> new RuntimeException("Consumer not found with id: " + consumerId));
        Message message = messageRepository.findById(ackRequestDTO.getMessageId())
                .orElseThrow(() -> new RuntimeException("Message not found with id: " + ackRequestDTO.getMessageId()));
            
        //checking message and consumer topics.
        if (!message.getTopic().equals(consumer.getTopic())) {
            throw new RuntimeException("Message with id: " + ackRequestDTO.getMessageId() + " does not belong to the topic of consumer with id: " + consumerId);
        }
        ConsumerMessageAttempt attempt=consumerMessageAttemptRepository.findByConsumerIdAndMessageId(consumerId,ackRequestDTO.getMessageId()).orElseThrow(()-> new RuntimeException("Consumer offset not found for consumer with id: " + consumerId));
        if(attempt.getRetryCount()>=MAX_RETRIES){
            DeadLetterQueue dlq=new DeadLetterQueue();
            dlq.setMessage(message);
            dlq.setConsumer(consumer);
            dlq.setRetryCount(attempt.getRetryCount());
            dlq.setReason(attempt.getLastErrorMessage());
            dlq.setFailesAt(LocalDateTime.now());
            deadLetterQueueRepository.save(dlq);
            attempt.setStatus(ProcessingStatus.FAILED);
        }
        else{
            attempt.setNextRetryAt(BackOffDelay(attempt.getRetryCount()));
            attempt.incrementRetryCount();
            attempt.setStatus(ProcessingStatus.RETRYING);
        }
        attempt.setLastErrorMessage(ackRequestDTO.getErrorMessage());
        attempt.setLeaseUntil(null);
        consumerMessageAttemptRepository.save(attempt);
        log.warn(
            "Message negatively acknowledged. consumerId={}, messageId={}, retryCount={}",
            consumerId,
            message.getId(),
            attempt.getRetryCount()
        );
    }

    @Transactional
    public void heartbeat(Long consumerId) {

    Consumer consumer = consumerRepository.findById(consumerId)
            .orElseThrow(() ->
                    new RuntimeException("Consumer not found"));

    consumer.setLastHeartbeat(LocalDateTime.now());
    consumer.setStatus(ConsumerStatus.ACTIVE);

    consumerRepository.save(consumer);
    }

    @Transactional
    public void markInactiveConsumers() {
        LocalDateTime timeout =
                LocalDateTime.now().minusSeconds(30);
        List<Consumer> inactiveConsumers =
            consumerRepository.findByStatusAndLastHeartbeatBefore(
                    ConsumerStatus.ACTIVE,
                        timeout
            );
        for (Consumer consumer : inactiveConsumers) {
            consumer.setStatus(ConsumerStatus.INACTIVE);
            consumerRepository.save(consumer);
        }
    }

    @Transactional
    public List<Long> markInactiveAndReturnGroupIds() {

    LocalDateTime timeout =
            LocalDateTime.now().minusSeconds(30);

    List<Consumer> inactiveConsumers =
            consumerRepository.findByStatusAndLastHeartbeatBefore(
                    ConsumerStatus.ACTIVE,
                    timeout
            );

    Set<Long> affectedGroups = new HashSet<>();

    for (Consumer consumer : inactiveConsumers) {

        System.out.println(
        "Marking consumer inactive: " + consumer.getId()
        );
        consumer.setStatus(ConsumerStatus.INACTIVE);

        affectedGroups.add(
                consumer.getConsumerGroup().getId()
        );
    }

    return new ArrayList<>(affectedGroups);
    }

    @Transactional
    public void sendHeartbeatsForAllConsumers() {

        List<Consumer> consumers =
                consumerRepository.findByStatus(ConsumerStatus.ACTIVE);
        for (Consumer consumer : consumers) {

            consumer.setLastHeartbeat(LocalDateTime.now());

        }
        consumerRepository.saveAll(consumers);
        System.out.println(
                "Heartbeats updated for " + consumers.size() + " consumers"
        );
    }

    @Transactional(readOnly = true)
    public List<Long> getGroupsWithActiveUnassignedConsumers() {

        List<Consumer> activeConsumers =
                consumerRepository.findByStatus(ConsumerStatus.ACTIVE);

        return activeConsumers.stream()
                .filter(consumer ->
                    !consumerPartitionAssignmentRepository.existsByConsumerId(consumer.getId()))
                .map(consumer -> consumer.getConsumerGroup().getId())
                .distinct()
                .toList();
    }

}