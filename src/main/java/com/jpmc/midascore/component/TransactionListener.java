package com.jpmc.midascore.component;

import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.TransactionRecordRepository;
import com.jpmc.midascore.repository.UserRepository;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TransactionListener {

    private final UserRepository userRepository;
    private final TransactionRecordRepository transactionRecordRepository;

    private int count = 0;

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

        count++;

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
                sender.getBalance()
                        >= transaction.getAmount()) {

            sender.setBalance(
                    sender.getBalance()
                            - transaction.getAmount()
            );

            recipient.setBalance(
                    recipient.getBalance()
                            + transaction.getAmount()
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

        if (count >= 20) {
            System.exit(0);
        }
    }
}