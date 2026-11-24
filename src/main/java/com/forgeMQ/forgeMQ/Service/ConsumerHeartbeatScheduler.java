package com.forgeMQ.forgeMQ.Service;

import java.util.List;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;


@Component 
public class ConsumerHeartbeatScheduler {
    private final ConsumerService consumerService;


    private final ConsumerRebalanceService rebalanceService;

    public ConsumerHeartbeatScheduler(
        ConsumerService consumerService,
        ConsumerRebalanceService rebalanceService
    ) {
        this.consumerService = consumerService;
        this.rebalanceService = rebalanceService;
    }
    @Scheduled(fixedDelay = 10000)
    public void checkHeartbeats() {

        List<Long> affectedGroupIds =
                consumerService.markInactiveAndReturnGroupIds();

        for (Long groupId : affectedGroupIds) {
            rebalanceService.rebalance(groupId);
        }
    }
}
