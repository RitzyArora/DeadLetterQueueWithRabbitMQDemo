package com.example.DeadLetterQueue;



import com.example.DeadLetterQueue.Config.RabbitConfig;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/produce")

public class MessageProducer {

    private final RabbitTemplate rabbitTemplate;

    public MessageProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    @PostMapping("/{msg}")
    public String sendMessage(@PathVariable String msg) {
        rabbitTemplate.convertAndSend(
                RabbitConfig.MAIN_EXCHANGE,
                RabbitConfig.MAIN_ROUTING_KEY,
                msg
        );
        return "Sent: " + msg;
    }
}

