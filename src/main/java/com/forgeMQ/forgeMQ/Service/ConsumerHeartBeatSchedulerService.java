package com.forgeMQ.forgeMQ.Service;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ConsumerHeartBeatSchedulerService {

    private final ConsumerService consumerService;

    public ConsumerHeartBeatSchedulerService(ConsumerService consumerService) {
            this.consumerService = consumerService;
    }

    @Scheduled(fixedRate = 10000)
    public void sendHeartbeats() {

        consumerService.sendHeartbeatsForAllConsumers();

    }
}
