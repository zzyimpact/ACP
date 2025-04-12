package uk.ac.ed.acp.cw2.service;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class RabbitMqService {

    private final RabbitTemplate rabbitTemplate;

    public RabbitMqService(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    // PUT 方法：向队列中发送消息
    public void sendMessages(String queueName, int messageCount, String studentId) {
        for (int i = 0; i < messageCount; i++) {
            String message = String.format("{\"uid\": \"%s\", \"counter\": %d}", studentId, i);
            rabbitTemplate.convertAndSend(queueName, message);
        }
    }

    // GET 方法：从队列中读取消息
    public List<String> receiveMessages(String queueName, int timeoutInMsec) {
        List<String> messages = new ArrayList<>();
        long startTime = System.currentTimeMillis();

        while (System.currentTimeMillis() - startTime < timeoutInMsec) {
            String message = (String) rabbitTemplate.receiveAndConvert(queueName);
            if (message != null) {
                messages.add(message);
            }
        }

        return messages;
    }
}