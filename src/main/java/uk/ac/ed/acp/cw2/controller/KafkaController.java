package uk.ac.ed.acp.cw2.controller;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/kafka")
public class KafkaController {

    private static final Logger logger = LoggerFactory.getLogger(KafkaController.class);
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;
    private final ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory;

    // 用于存储每个 Topic 消费到的消息
    private final Map<String, List<String>> topicMessages = new ConcurrentHashMap<>();

    public KafkaController(KafkaTemplate<String, String> kafkaTemplate,
                           KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry,
                           ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory) {
        this.kafkaTemplate = kafkaTemplate;
        this.kafkaListenerEndpointRegistry = kafkaListenerEndpointRegistry;
        this.kafkaListenerContainerFactory = kafkaListenerContainerFactory;
    }

    /**
     * PUT 方法：将 {messageCount} 条消息写入 Kafka Topic
     */
    @PutMapping("/{writeTopic}/{messageCount}")
    public void sendMessages(@PathVariable String writeTopic, @PathVariable int messageCount) {
        logger.info("Writing {} messages to Kafka topic {}", messageCount, writeTopic);

        for (int i = 0; i < messageCount; i++) {
            String message = String.format("{\"uid\": \"s12345678\", \"counter\": %d}", i);
            kafkaTemplate.send(writeTopic, message).whenComplete((result, ex) -> {
                if (ex == null) {
                    logger.info("Message sent successfully: {}", message);
                } else {
                    logger.error("Failed to send message: {}", message, ex);
                }
            });
        }
    }

    /**
     * GET 方法：从 Kafka Topic 读取消息
     */
    @GetMapping("/{readTopic}/{timeoutInMsec}")
    public List<String> receiveMessages(@PathVariable String readTopic, @PathVariable int timeoutInMsec) {
        logger.info("Reading messages from Kafka topic {} with timeout {} ms", readTopic, timeoutInMsec);

        // 如果该 Topic 没有被监听，则动态创建监听器
        if (!topicMessages.containsKey(readTopic)) {
            topicMessages.put(readTopic, Collections.synchronizedList(new ArrayList<>()));
            createListenerForTopic(readTopic); // 动态创建监听器
        }

        List<String> result = new ArrayList<>();
        long startTime = System.currentTimeMillis();
        long timeoutTime = startTime + timeoutInMsec;

        while (System.currentTimeMillis() <= timeoutTime) {
            List<String> messages = topicMessages.get(readTopic);
            if (!messages.isEmpty()) {
                synchronized (messages) {
                    result.addAll(messages); // 将消费到的消息添加到结果中
                    messages.clear(); // 清空已读取的消息
                }
                break; // 一旦读取到消息，立即返回
            }
            try {
                TimeUnit.MILLISECONDS.sleep(50); // 避免过多占用 CPU
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Thread interrupted", e);
            }
        }

        return result;
    }

    /**
     * 动态创建 Kafka 消费者监听器
     */
    public void createListenerForTopic(String topic) {
    String listenerId = "dynamic-listener-" + topic;
    if (kafkaListenerEndpointRegistry.getListenerContainer(listenerId) != null) {
        logger.info("Listener for topic {} already exists.", topic);
        return;
    }

    logger.info("Creating new listener for topic {}", topic);
    ConcurrentMessageListenerContainer<String, String> container =
        kafkaListenerContainerFactory.createContainer(topic);
    container.getContainerProperties().setGroupId("dynamic-group-" + topic);
    container.setupMessageListener((MessageListener<String, String>) record -> {
        logger.info("Dynamically consumed message from topic {}: {}", topic, record.value());
        topicMessages.get(topic).add(record.value());
    });

    // 为容器设置 Bean 名称
    container.setBeanName(listenerId);

    // 启动监听容器
    container.start();
    logger.info("Listener for topic {} started successfully.", topic);
}
}

/* 
@RestController
@RequestMapping("/kafka")
public class KafkaController {

    private static final Logger logger = LoggerFactory.getLogger(KafkaController.class);
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final List<String> messages = new ArrayList<>(); // 用于存储消费到的消息

    public KafkaController(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    
     //PUT 方法：将 {messageCount} 条消息写入 Kafka Topic
     
    @PutMapping("/{writeTopic}/{messageCount}")
    public void sendMessages(@PathVariable String writeTopic, @PathVariable int messageCount) {
        logger.info("Writing {} messages to Kafka topic {}", messageCount, writeTopic);

        for (int i = 0; i < messageCount; i++) {
            String message = String.format("{\"uid\": \"s12345678\", \"counter\": %d}", i);
            kafkaTemplate.send(writeTopic, message); // 发送消息
            logger.info(" [x] Sent message: {} to topic {}", message, writeTopic);
        }
    }

    
      //Kafka 消费者：监听指定 Topic
     
    @KafkaListener(topics = "#{'${kafka.topics:defaultTopic}'.split(',')}", groupId = "group_id")
    public void listen(ConsumerRecord<String, String> record) {
        logger.info("Consumed message: {}", record.value());
        synchronized (messages) {
            messages.add(record.value()); // 保存消息
        }
    }

    
     //* GET 方法：从 Kafka Topic 读取消息
     
    @GetMapping("/{readTopic}/{timeoutInMsec}")
    public List<String> receiveMessages(@PathVariable String readTopic, @PathVariable int timeoutInMsec) {
        logger.info("Reading messages from Kafka topic {} with timeout {} ms", readTopic, timeoutInMsec);
        long startTime = System.currentTimeMillis();
        long timeoutTime = startTime + timeoutInMsec;

        List<String> result = new ArrayList<>();
        synchronized (messages) {
            while (System.currentTimeMillis() <= timeoutTime) {
                if (!messages.isEmpty()) {
                    result.addAll(messages);
                    messages.clear(); // 清空已读取的消息
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(50); // 避免过多占用 CPU
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Thread interrupted", e);
                }
            }
        }

        return result;
    }
}
 */