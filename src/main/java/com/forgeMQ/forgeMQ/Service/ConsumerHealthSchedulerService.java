package com.forgeMQ.forgeMQ.Service;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;


@Component
public class ConsumerHealthSchedulerService {

    private final ConsumerService consumerService;
    private final ConsumerRebalanceService rebalanceService;

    public ConsumerHealthSchedulerService(
            ConsumerService consumerService,
            ConsumerRebalanceService rebalanceService) {

        this.consumerService = consumerService;
        this.rebalanceService = rebalanceService;
    }

    @Scheduled(fixedDelay = 5000)
    public void checkConsumerHealth() {

        System.out.println("Health scheduler executing...");

        //Give expired consumers
        List<Long> groupIds =
                consumerService.markInactiveAndReturnGroupIds();

        List<Long> recoveredGroups =
            consumerService.getGroupsWithActiveUnassignedConsumers();
        Set<Long> affectedGroups = new HashSet<>(groupIds);
        affectedGroups.addAll(recoveredGroups);
        System.out.println("Affected groups: " + affectedGroups );

        for (Long groupId : affectedGroups) {
            System.out.println("Triggering rebalance: " + groupId);

            rebalanceService.rebalance(groupId);
        }
    }
}
