package com.jpmc.midascore.component;

import com.jpmc.midascore.foundation.Transaction;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TransactionListener {

    private int count = 0;

    @KafkaListener(
            topics = "${general.kafka-topic}",
            groupId = "midas-group"
    )
    public void receive(Transaction transaction) {

        count++;

        System.out.println(
                "AMOUNT = " +
                transaction.getAmount()
        );

        if (count >= 4) {
            System.exit(0);
        }
    }
}