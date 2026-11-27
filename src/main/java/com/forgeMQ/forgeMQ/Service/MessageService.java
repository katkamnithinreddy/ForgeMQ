package com.forgeMQ.forgeMQ.Service;

import java.util.List;
import java.util.Comparator;

import org.springframework.stereotype.Service;
import jakarta.transaction.Transactional;

import com.forgeMQ.forgeMQ.DTOs.PublishMessageRequestDTO;
import com.forgeMQ.forgeMQ.Entity.Message;
import com.forgeMQ.forgeMQ.Entity.Partition;
import com.forgeMQ.forgeMQ.Entity.Topic;
import com.forgeMQ.forgeMQ.Repository.MessageRepository;
import com.forgeMQ.forgeMQ.Repository.PartitionRepository;
import com.forgeMQ.forgeMQ.Repository.TopicRepository;

@Service 
public class MessageService {
    private final MessageRepository messageRepository;
    private final TopicRepository topicRepository;
    private final PartitionRepository partitionRepository;

    public MessageService(MessageRepository messageRepository, TopicRepository topicRepository,
            PartitionRepository partitionRepository) {
        this.messageRepository = messageRepository;
        this.topicRepository = topicRepository;
        this.partitionRepository = partitionRepository;
    }

    
    @Transactional
    public Message publishMessage(
            String topicName,
            PublishMessageRequestDTO requestDTO) {

        Topic topic = topicRepository.findByName(topicName)
                .orElseThrow(() ->
                        new RuntimeException(
                                "Topic with name " + topicName + " not found"));

        List<Partition> partitions =
                partitionRepository.findByTopicId(topic.getId());

        if (partitions.isEmpty()) {
            throw new RuntimeException(
                    "No partitions found for topic with name " + topicName);
        }

        partitions.sort(
                Comparator.comparing(Partition::getPartitionNumber)
        );

        Partition partition =
                selectPartition(partitions, requestDTO.getMessageKey());

        // Lock partition
        Partition lockedPartition =
                partitionRepository.findByIdForUpdate(partition.getId())
                        .orElseThrow(() ->
                                new RuntimeException(
                                        "Partition with id " +
                                        partition.getId() + " not found"));

        // Find latest offset for this partition
        Long currentOffset =
                messageRepository.findAllByTopic(topic).stream()
                        .filter(message ->
                                message.getPartition() != null
                                && message.getPartition().getId()
                                        .equals(lockedPartition.getId())
                                && message.getPartitionOffset() != null)
                        .map(Message::getPartitionOffset)
                        .max(Comparator.naturalOrder())
                        .orElse(0L);

        Long newOffset = currentOffset + 1;

        Message message =
                new Message(topic, requestDTO.getPayload());

        message.setPartition(lockedPartition);
        message.setPartitionOffset(newOffset);

        return messageRepository.save(message);
    }


    private Partition selectPartition(
            List<Partition> partitions,
            String messageKey) {

        if (messageKey == null || messageKey.isBlank()) {
            return partitions.get(0);
        }

        int index = Math.floorMod(
            messageKey.hashCode(),
            partitions.size()
        );

        return partitions.get(index);
    }

    
    public List<Message> getMessagesByTopic(String topicName) {
        Topic topic = topicRepository.findByName(topicName)
                .orElseThrow(() -> new RuntimeException("Topic with name " + topicName + " not found"));
        return messageRepository.findAllByTopic(topic);
    }
}
