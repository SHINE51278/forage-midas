package com.jpmc.midascore.component;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.TransactionRecordRepository;
import com.jpmc.midascore.repository.UserRepository;

@Component
public class TransactionListener {

    private final UserRepository userRepository;
    private final TransactionRecordRepository transactionRecordRepository;

    public TransactionListener(
            UserRepository userRepository,
            TransactionRecordRepository transactionRecordRepository
    ) {
        this.userRepository = userRepository;
        this.transactionRecordRepository = transactionRecordRepository;
    }

    @KafkaListener(
            topics = "${general.kafka-topic}",
            groupId = "midas-group"
    )
    public void receive(Transaction transaction) {

        UserRecord sender =
                userRepository.findById(
                        transaction.getSenderId()
                );

        UserRecord recipient =
                userRepository.findById(
                        transaction.getRecipientId()
                );

        if (sender != null &&
                recipient != null &&
                sender.getBalance() >= transaction.getAmount()) {

            sender.setBalance(
                    sender.getBalance()
                            - transaction.getAmount()
            );

            double incentive = 0;

            try {

                RestTemplate restTemplate =
                        new RestTemplate();

                Map response =
                        restTemplate.postForObject(
                                "http://localhost:8081/incentive",
                                transaction,
                                Map.class
                        );

                if (response != null &&
                        response.get("amount") != null) {

                   incentive =
                                Float.parseFloat(
                                        response.get("amount").toString()
                                );
                }

            } catch (Exception e) {

                System.out.println(
                        "Incentive request failed"
                );
            }

          recipient.setBalance(
        recipient.getBalance()
                + transaction.getAmount()
                + (float) incentive
);

            userRepository.save(sender);
            userRepository.save(recipient);

            transactionRecordRepository.save(
                    new TransactionRecord(
                            sender,
                            recipient,
                            transaction.getAmount()
                    )
            );

            System.out.println(
                    "Processed: " + transaction
            );
        }
    }
}