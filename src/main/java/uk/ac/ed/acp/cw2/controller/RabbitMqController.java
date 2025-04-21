package uk.ac.ed.acp.cw2.controller;


import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

import uk.ac.ed.acp.cw2.data.RuntimeEnvironment;

/**
 * RabbitMqController is a REST controller that provides endpoints for sending and receiving stock symbols
 * through RabbitMQ. This class interacts with a RabbitMQ environment which is configured dynamically during runtime.
 */

 /* 
@RestController()
@RequestMapping("/api/v1/rabbitmq")
public class RabbitMqController {

    private static final Logger logger = LoggerFactory.getLogger(RabbitMqController.class);
    private final RuntimeEnvironment environment;
    private final String[] stockSymbols = "AAPL,MSFT,GOOG,AMZN,TSLA,JPMC,CATP,UNIL,LLOY".split(",");

    private ConnectionFactory factory = null;

    public RabbitMqController(RuntimeEnvironment environment) {
        this.environment = environment;
        factory = new ConnectionFactory();
        factory.setHost(environment.getRabbitMqHost());
        factory.setPort(environment.getRabbitMqPort());
    }


    public final String StockSymbolsConfig = "stock.symbols";

    @PostMapping("/sendStockSymbols/{queueName}/{symbolCount}")
    public void sendStockSymbols(@PathVariable String queueName, @PathVariable int symbolCount) {
        logger.info("Writing {} symbols in queue {}", symbolCount, queueName);

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            channel.queueDeclare(queueName, false, false, false, null);

            for (int i = 0; i < symbolCount; i++) {
                final String symbol = stockSymbols[new Random().nextInt(stockSymbols.length)];
                final String value = String.valueOf(i);

                String message = String.format("%s:%s", symbol, value);

                channel.basicPublish("", queueName, null, message.getBytes());
                System.out.println(" [x] Sent message: " + message + " to queue: " + queueName);
            }

            logger.info("{} record(s) sent to Kafka\n", symbolCount);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @GetMapping("/receiveStockSymbols/{queueName}/{consumeTimeMsec}")
    public List<String> receiveStockSymbols(@PathVariable String queueName, @PathVariable int consumeTimeMsec) {
        logger.info(String.format("Reading stock-symbols from queue %s", queueName));
        List<String> result = new ArrayList<>();

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {


            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                System.out.printf("[%s]:%s -> %s", queueName, delivery.getEnvelope().getRoutingKey(), message);
                result.add(message);
            };

            System.out.println("start consuming events - to stop press CTRL+C");
            // Consume with Auto-ACK
            channel.basicConsume(queueName, true, deliverCallback, consumerTag -> {});
            Thread.sleep(consumeTimeMsec);

            System.out.printf("done consuming events. %d record(s) received\n", result.size());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return result;
    }
}
*/

@RestController()
@RequestMapping("/rabbitMq") // 修改路径以满足要求
public class RabbitMqController {

    private static final Logger logger = LoggerFactory.getLogger(RabbitMqController.class);
    private final RuntimeEnvironment environment;

    private ConnectionFactory factory = null;

    public RabbitMqController(RuntimeEnvironment environment) {
        this.environment = environment;
        factory = new ConnectionFactory();
        factory.setHost(environment.getRabbitMqHost());
        factory.setPort(environment.getRabbitMqPort());
    }

    // 添加 PUT 方法：将消息写入队列
    @PutMapping("/{queueName}/{messageCount}")
    public void sendMessages(@PathVariable String queueName, @PathVariable int messageCount) {
        logger.info("Writing {} messages to queue {}", messageCount, queueName);

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            // 声明队列
            channel.queueDeclare(queueName, false, false, false, null);

            for (int i = 0; i < messageCount; i++) {
                // 构造消息
                String message = String.format("{\"uid\": \"s12345678\", \"counter\": %d}", i);
                
                // 发送消息到队列
                channel.basicPublish("", queueName, null, message.getBytes(StandardCharsets.UTF_8));
                logger.info(" [x] Sent message: {} to queue {}", message, queueName);
            }
        } catch (IOException | TimeoutException e) {
            logger.error("Failed to send messages to queue {}: {}", queueName, e.getMessage());
            throw new RuntimeException(e);
        }
    }

    // 添加 GET 方法：从队列中读取消息
    @GetMapping("/{queueName}/{timeoutInMsec}")
    public List<String> receiveMessages(@PathVariable String queueName, @PathVariable int timeoutInMsec) {
        logger.info("Reading messages from queue {} with timeout {} ms", queueName, timeoutInMsec);
        List<String> result = new ArrayList<>();

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            long startTime = System.currentTimeMillis();

            // 声明回调函数以处理接收到的消息
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                logger.info("Received message: {} from queue {}", message, queueName);
                result.add(message);
            };

            // 开始消费消息
            channel.basicConsume(queueName, true, deliverCallback, consumerTag -> {});

            // 等待指定时间或消息消费完成
            while (System.currentTimeMillis() - startTime < timeoutInMsec) {
                Thread.sleep(100); // 稍作等待以避免过多资源消耗
            }

        } catch (Exception e) {
            logger.error("Failed to read messages from queue {}: {}", queueName, e.getMessage());
            throw new RuntimeException(e);
        }

        logger.info("Done reading messages. {} message(s) received.", result.size());
        return result;
    }
}
