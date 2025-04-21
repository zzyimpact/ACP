package uk.ac.ed.acp.cw2.controller;

import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.fasterxml.jackson.databind.ObjectMapper;

@RestController
@RequestMapping()
public class TransformMessagesController {

    private static final Logger logger = LoggerFactory.getLogger(TransformMessagesController.class);

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();

    // Metrics for tracking statistics
    private int totalMessagesProcessed = 0;
    private int totalMessagesWritten = 0;
    private int totalRedisUpdates = 0;
    private double totalValueWritten = 0.0;
    private double totalAdded = 0.0;

    @PostMapping("/transformMessages")
    public void transformMessages(@RequestBody Map<String, Object> requestBody) {
        String readQueue = (String) requestBody.get("readQueue");
        String writeQueue = (String) requestBody.get("writeQueue");
        int messageCount = (int) requestBody.get("messageCount");

        logger.info("Starting message transformation: Read from '{}', Write to '{}', Message count: {}", readQueue, writeQueue, messageCount);

        int processedCount = 0;

        while (processedCount < messageCount) {
            try {
                // Read a message from RabbitMQ
                Object rawMessage = rabbitTemplate.receiveAndConvert(readQueue);
                if (rawMessage == null) {
                    // No more messages to process
                    //logger.info("No messages available in queue '{}'. Waiting...", readQueue);
                    Thread.sleep(100); // Wait before retrying
                    continue;
                }
                logger.info("Raw message from RabbitMQ: {}", rawMessage);
                // Parse the message
                Map<String, Object> message = (Map<String, Object>) rawMessage;
                processedCount++;
                totalMessagesProcessed++;
                logger.info("====================={}/{}", processedCount, messageCount);
                if (message.containsKey("version") && message.containsKey("value")) {
                    // Handle "normal" message
                    logger.info("@@@@@@@@@@@@@@@@@@@@@@222222");
                    handleNormalMessage(message, writeQueue);
                } else if (message.containsKey("key")) {
                    // Handle "tombstone" message
                    logger.info("^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^");
                    handleTombstoneMessage(message, writeQueue);
                } else {
                    logger.warn("Invalid message format: {}", message);
                }
            } catch (Exception e) {
                logger.error("Error processing message: {}", e.getMessage(), e);
            }
        }

        logger.info("Message transformation completed.");
    }

    private void handleNormalMessage(Map<String, Object> message, String writeQueue) {
        String key = (String) message.get("key");
        int version = (int) message.get("version");
        double value = ((Number) message.get("value")).doubleValue();

        // Check Redis for the key
        Map<String, Object> redisEntry = (Map<String, Object>) redisTemplate.opsForValue().get(key);

        if (redisEntry != null) {
            int redisVersion = (int) redisEntry.get("version");
            if (version <= redisVersion) {
                // If the version in Redis is greater or equal, pass the message as-is
                sendToQueue(writeQueue, message);
                totalValueWritten += value;
                totalMessagesWritten++;
                return;
            }
        }

        // Update Redis if new or higher version
        Map<String, Object> newRedisEntry = new HashMap<>();
        newRedisEntry.put("version", version);
        newRedisEntry.put("value", value);
        redisTemplate.opsForValue().set(key, newRedisEntry);
        totalRedisUpdates++;

        // Modify the value and send to the queue
        value += 10.5;
        message.put("value", value);
        sendToQueue(writeQueue, message);

        totalValueWritten += value;
        totalAdded += 10.5;
        totalMessagesWritten++;
    }

    private void handleTombstoneMessage(Map<String, Object> message, String writeQueue) {
        String key = (String) message.get("key");

        // Remove the key from Redis
        redisTemplate.delete(key);

        // Prepare and send a special packet to the write queue
        Map<String, Object> specialPacket = new HashMap<>();
        specialPacket.put("totalMessagesWritten", totalMessagesWritten);
        specialPacket.put("totalMessagesProcessed", totalMessagesProcessed);
        specialPacket.put("totalRedisUpdates", totalRedisUpdates);
        specialPacket.put("totalValueWritten", totalValueWritten);
        specialPacket.put("totalAdded", totalAdded);

        sendToQueue(writeQueue, specialPacket);
    }

    private void sendToQueue(String queueName, Map<String, Object> message) {
        try {
            rabbitTemplate.convertAndSend(queueName, message);
            logger.info("Message sent to queue '{}': {}", queueName, message);
        } catch (Exception e) {
            logger.error("Failed to send message to queue '{}': {}", queueName, e.getMessage(), e);
        }
    }
}
