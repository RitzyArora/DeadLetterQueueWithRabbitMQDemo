package com.example.DeadLetterQueue.Config;


import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitConfig {

    public static final String MAIN_EXCHANGE = "main.exchange";
    public static final String MAIN_QUEUE = "main.queue";
    public static final String MAIN_ROUTING_KEY = "main.routing";

    public static final String RETRY_QUEUE = "retry.queue";
    public static final String DLQ_QUEUE = "dlq.queue";

    // 1. Main Exchange
    @Bean
    DirectExchange mainExchange() {
        return new DirectExchange(MAIN_EXCHANGE);
    }

    // 2. Main Queue (with DLQ)
    @Bean
    Queue mainQueue() {
        return QueueBuilder.durable(MAIN_QUEUE)
                .withArgument("x-dead-letter-exchange", MAIN_EXCHANGE) // retry/dlq binding
                .withArgument("x-dead-letter-routing-key", RETRY_QUEUE) // on failure -> retry queue
                .build();
    }

    @Bean
    Binding mainBinding(Queue mainQueue, DirectExchange mainExchange) {
        return BindingBuilder.bind(mainQueue)
                .to(mainExchange)
                .with(MAIN_ROUTING_KEY);
    }

    // 3. Retry Queue (messages here go back to main after delay)
    @Bean
    Queue retryQueue() {
        return QueueBuilder.durable(RETRY_QUEUE)
                .withArgument("x-message-ttl", 5000) // 5s retry delay
                .withArgument("x-dead-letter-exchange", MAIN_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", MAIN_ROUTING_KEY)
                .build();
    }

    @Bean
    Binding retryBinding(Queue retryQueue, DirectExchange mainExchange) {
        return BindingBuilder.bind(retryQueue)
                .to(mainExchange)
                .with(RETRY_QUEUE);
    }

    // 4. Dead Letter Queue
    @Bean
    Queue dlqQueue() {
        return QueueBuilder.durable(DLQ_QUEUE).build();
    }

    @Bean
    Binding dlqBinding(Queue dlqQueue, DirectExchange mainExchange) {
        return BindingBuilder.bind(dlqQueue)
                .to(mainExchange)
                .with(DLQ_QUEUE);
    }
}

