package com.example.DeadLetterQueue;



import com.example.DeadLetterQueue.Config.RabbitConfig;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.support.ListenerExecutionFailedException;
import org.springframework.stereotype.Component;



import java.nio.charset.StandardCharsets;


@Component
public class MessageConsumer {

    private static final int MAX_RETRIES = 3;
    private final RabbitTemplate rabbitTemplate;

    public MessageConsumer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    @RabbitListener(queues = RabbitConfig.MAIN_QUEUE)
    public void receiveMessage(Message amqpMessage) {
        String body = new String(amqpMessage.getBody(), StandardCharsets.UTF_8);

        // Read retry count header (default 0)
        int retryCount;
        if (amqpMessage.getMessageProperties().getHeaders().containsKey("x-retry-count")) {
            retryCount = (int) amqpMessage.getMessageProperties().getHeaders().get("x-retry-count");
        } else {
            retryCount = 0;
        }

        try {
            System.out.println("Received message: "+body+" "+retryCount);

            if (body.contains("fail")) {
                throw new RuntimeException("Simulated failure");
            }

            System.out.println("Processed successfully: "+body);

        } catch (Exception e) {
            System.out.println("Processing failed for message: "+body+" "+e.getMessage());

            if (retryCount < MAX_RETRIES) {
                // Re-publish to retry queue with incremented retry-count header
                rabbitTemplate.convertAndSend(
                        RabbitConfig.MAIN_EXCHANGE,
                        RabbitConfig.RETRY_QUEUE,
                        body,
                        msg -> {
                            msg.getMessageProperties().getHeaders().put("x-retry-count", retryCount + 1);
                            return msg;
                        }
                );
                System.out.println("Message requeued for retry "+retryCount+" "+body);

            } else {
                // Send to DLQ
                rabbitTemplate.convertAndSend(
                        RabbitConfig.MAIN_EXCHANGE,
                        RabbitConfig.DLQ_QUEUE,
                        body
                );
                System.out.println("Message moved to DLQ: "+body);
            }
        }
    }

    @RabbitListener(queues = RabbitConfig.DLQ_QUEUE)
    public void handleDlq(String message) {
        System.out.println("DLQ message: "+message);
    }
}

