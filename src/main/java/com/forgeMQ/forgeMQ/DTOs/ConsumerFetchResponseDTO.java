package com.forgeMQ.forgeMQ.DTOs;

import java.util.List;

import com.forgeMQ.forgeMQ.Entity.Message;


public class ConsumerFetchResponseDTO {

    private Long consumerId;

    private Long generation;

    private List<Message> messages;

    public ConsumerFetchResponseDTO(Long consumerId, Long generation, List<Message> messages) {
        this.consumerId = consumerId;
        this.generation = generation;
        this.messages = messages;
    }
    // getters and setters
    public Long getConsumerId() {
        return consumerId;
    }

    public void setConsumerId(Long consumerId) {
        this.consumerId = consumerId;
    }

    public Long getGeneration() {
        return generation;
    }

    public void setGeneration(Long generation) {
        this.generation = generation;
    }

    public List<Message> getMessages() {
        return messages;
    }

    public void setMessages(List<Message> messages) {
        this.messages = messages;
    }
}