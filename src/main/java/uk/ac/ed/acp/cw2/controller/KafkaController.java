package uk.ac.ed.acp.cw2.controller;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

import com.fasterxml.jackson.databind.ObjectMapper;


@RestController
@RequestMapping()
public class KafkaController {
    @Value("${acp.storage-service.url}")
    private String storageServiceUrl;

    private static final Logger logger = LoggerFactory.getLogger(KafkaController.class);
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;
    private final ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory;

    private final ObjectMapper objectMapper = new ObjectMapper(); // For JSON handling
    private final RestTemplate restTemplate = new RestTemplate(); // For AcpStorageService calls
    private final RabbitTemplate rabbitTemplate; // 用于与 RabbitMQ 通信

    // 用于存储每个 Topic 消费到的消息
    private final Map<String, List<String>> topicMessages = new ConcurrentHashMap<>();

    public KafkaController(KafkaTemplate<String, String> kafkaTemplate,
                           KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry,
                           ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory,
                           RabbitTemplate rabbitTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.kafkaListenerEndpointRegistry = kafkaListenerEndpointRegistry;
        this.kafkaListenerContainerFactory = kafkaListenerContainerFactory;
        this.rabbitTemplate = rabbitTemplate;
        /* 
        this.rabbitTemplate.setConfirmCallback((correlationData, ack, cause) -> {
            if (ack) {
                logger.info("=====================================Message successfully sent to RabbitMQ");
            } else {
                logger.error("Failed to send message to RabbitMQ: {}", cause);
            }
        });
        */
    }

    //PUT 方法：将 {messageCount} 条消息写入 Kafka Topic
    @PutMapping("/kafka/{writeTopic}/{messageCount}")
    public void sendMessages(@PathVariable String writeTopic, @PathVariable int messageCount) {
        logger.info("Writing {} messages to Kafka topic {}", messageCount, writeTopic);

        for (int i = 0; i < messageCount; i++) {
            String message = String.format("{\"uid\": \"s2770263\", \"counter\": %d}", i);
            kafkaTemplate.send(writeTopic, message).whenComplete((result, ex) -> {
                if (ex == null) {
                    logger.info("Message sent successfully: {}", message);
                } else {
                    logger.error("Failed to send message: {}", message, ex);
                }
            });
        }
    }

    //GET 方法：从 Kafka Topic 读取消息
    @GetMapping("/kafka/{readTopic}/{timeoutInMsec}")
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

    // 动态创建 Kafka 消费者监听器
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

    @PostMapping("/processMessages")
    public void processMessages(@RequestBody Map<String, Object> requestBody) {
        String readTopic = (String) requestBody.get("readTopic");
        String writeQueueGood = (String) requestBody.get("writeQueueGood");
        String writeQueueBad = (String) requestBody.get("writeQueueBad");
        int messageCount = (int) requestBody.get("messageCount");

        logger.info("###################################################Processing {} messages from Kafka topic '{}'", messageCount, readTopic);

        // Kafka Consumer 配置
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"); // Kafka broker 地址
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "processMessages-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // 从头读取
        logger.info("######1111#############################################");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(readTopic));

        logger.info("#######################222############################");
        double runningTotalValue = 0.0;
        int goodCount = 0;
        int badCount = 0;

        try {
            List<Map<String, Object>> goodMessages = new ArrayList<>();
            List<Map<String, Object>> badMessages = new ArrayList<>();
            //logger.info("###############333####################################");
            while (goodMessages.size() + badMessages.size() < messageCount) {
                //logger.info("###############4444444444####################################");
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                //logger.info("#####################55555555##############################");
                
                for (ConsumerRecord<String, String> record : records) {
                    //logger.info("####################66666666666###############################");
                    if (goodMessages.size() + badMessages.size() >= messageCount) {
                        //logger.info("####################7777777777###############################");
                        break;
                    }
                    //logger.info("####################88888888888###############################");
                    // 解析 Kafka 消息
                    Map<String, Object> message = objectMapper.readValue(record.value(), Map.class);
                    String key = (String) message.get("key");
                    String uid = (String) message.get("uid");
                    double value = ((Number) message.get("value")).doubleValue();

                    if (key.length() == 3 || key.length() == 4) { // Good packet
                        runningTotalValue += value;
                        message.put("runningTotalValue", runningTotalValue);

                        // 将消息存储到 AcpStorageService
                        String uuid = storeInAcpStorageService(message);
                        message.put("uuid", uuid);

                        goodMessages.add(message);

                        // 将消息发送到 RabbitMQ 的 Good Queue
                        logger.info("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@2");
                        rabbitTemplate.convertAndSend(writeQueueGood, objectMapper.writeValueAsString(message));
                        goodCount++;
                    } else { // Bad packet
                        badMessages.add(message);

                        // 将消息发送到 RabbitMQ 的 Bad Queue
                        logger.info("^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^");
                        rabbitTemplate.convertAndSend(writeQueueBad, objectMapper.writeValueAsString(message));
                        badCount++;
                    }
                }
            }

            logger.info("#########################999999999##########################");
            // 发送 TOTAL 消息到 Good Queue
            Map<String, Object> goodTotalMessage = createTotalMessage("TOTAL", runningTotalValue, goodCount);
            rabbitTemplate.convertAndSend(writeQueueGood, objectMapper.writeValueAsString(goodTotalMessage));

            // 发送 TOTAL 消息到 Bad Queue
            Map<String, Object> badTotalMessage = createTotalMessage("TOTAL", badMessages.stream()
                .mapToDouble(msg -> ((Number) msg.get("value")).doubleValue()).sum(), badCount);
            logger.info("##(((((((((((((((((((((((((())))))))))))))))))))))))))####");
            rabbitTemplate.convertAndSend(writeQueueBad, objectMapper.writeValueAsString(badTotalMessage));

            logger.info("###################################################Processed {} good messages and {} bad messages.", goodCount, badCount);
        } catch (Exception e) {
            logger.error("###################################################Error processing messages: {}", e.getMessage(), e);
        } finally {
            consumer.close();
        }
    }

    private String storeInAcpStorageService(Map<String, Object> message) {
        try {
            String url = storageServiceUrl;
            String response = restTemplate.postForObject(url, message, String.class);

            // 假设 AcpStorageService 返回的是一个 UUID
            logger.info("$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$storeInAcpStorageService.");
            return response;
        } catch (Exception e) {
            logger.error("Error storing message in AcpStorageService: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to store message in AcpStorageService");
        }
    }

    private Map<String, Object> createTotalMessage(String key, double totalValue, int count) {
        Map<String, Object> totalMessage = new HashMap<>();
        totalMessage.put("uid", "s2770263"); // 替换为你的 UID
        totalMessage.put("key", key);
        totalMessage.put("value", totalValue);
        totalMessage.put("count", count);
        totalMessage.put("comment", ""); // Comment 是必须的，但内容不重要
        return totalMessage;
    }





    /* 
    @PostMapping("/processMessages")
    public void processMessages(@RequestBody Map<String, Object> requestBody) {
        String readTopic = (String) requestBody.get("readTopic");
        String writeQueueGood = (String) requestBody.get("writeQueueGood");
        String writeQueueBad = (String) requestBody.get("writeQueueBad");
        int messageCount = (int) requestBody.get("messageCount");

        logger.info("Processing {} messages from topic '{}'", messageCount, readTopic);

        // Kafka Consumer configuration
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"); // Change to your Kafka broker
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "processMessages-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // Always start from the beginning

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(readTopic));

        double runningTotalValue = 0.0;
        int goodCount = 0;
        int badCount = 0;

        try {
            List<Map<String, Object>> goodMessages = new ArrayList<>();
            List<Map<String, Object>> badMessages = new ArrayList<>();

            while (goodMessages.size() + badMessages.size() < messageCount) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    if (goodMessages.size() + badMessages.size() >= messageCount) {
                        break;
                    }

                    // Parse the Kafka message
                    Map<String, Object> message = objectMapper.readValue(record.value(), Map.class);
                    String key = (String) message.get("key");
                    String uid = (String) message.get("uid");
                    double value = ((Number) message.get("value")).doubleValue();

                    if (key.length() == 3 || key.length() == 4) { // Good packet
                        runningTotalValue += value;
                        message.put("runningTotalValue", runningTotalValue);

                        // Store the good message in AcpStorageService
                        String uuid = storeInAcpStorageService(message);
                        message.put("uuid", uuid);

                        goodMessages.add(message);

                        // Write to the good queue
                        kafkaTemplate.send(writeQueueGood, objectMapper.writeValueAsString(message));
                        goodCount++;
                    } else { // Bad packet
                        badMessages.add(message);

                        // Write directly to the bad queue
                        kafkaTemplate.send(writeQueueBad, objectMapper.writeValueAsString(message));
                        badCount++;
                    }
                }
            }

            // Write TOTAL messages to both queues
            Map<String, Object> goodTotalMessage = createTotalMessage("TOTAL", runningTotalValue, goodCount);
            kafkaTemplate.send(writeQueueGood, objectMapper.writeValueAsString(goodTotalMessage));

            Map<String, Object> badTotalMessage = createTotalMessage("TOTAL", badMessages.stream()
                .mapToDouble(msg -> ((Number) msg.get("value")).doubleValue()).sum(), badCount);
            kafkaTemplate.send(writeQueueBad, objectMapper.writeValueAsString(badTotalMessage));

            logger.info("Processed {} good messages and {} bad messages.", goodCount, badCount);
        } catch (Exception e) {
            logger.error("Error processing messages: {}", e.getMessage(), e);
        } finally {
            consumer.close();
        }
    }

    private String storeInAcpStorageService(Map<String, Object> message) {
        try {
            String url = "https://acp-storage.azurewebsites.net/";
            String response = restTemplate.postForObject(url, message, String.class);

            // Assuming the AcpStorageService returns a UUID in the response body
            return response;
        } catch (Exception e) {
            logger.error("Error storing message in AcpStorageService: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to store message in AcpStorageService");
        }
    }

    private Map<String, Object> createTotalMessage(String key, double totalValue, int count) {
        Map<String, Object> totalMessage = new HashMap<>();
        totalMessage.put("uid", "sXXXXXX"); // Replace with your UID
        totalMessage.put("key", key);
        totalMessage.put("value", totalValue);
        totalMessage.put("count", count);
        totalMessage.put("comment", ""); // Comment is not relevant
        return totalMessage;
    }

    
    */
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