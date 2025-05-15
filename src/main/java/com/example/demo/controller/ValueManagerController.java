package com.example.demo.controller;

import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

import com.example.demo.service.ValueManagerService;

@RestController
@RequestMapping("/api")
public class ValueManagerController {

    private final ValueManagerService valueManagerService;

    public ValueManagerController(ValueManagerService valueManagerService) {
        this.valueManagerService = valueManagerService;
    }

    // 1. GET /uuid - Return student ID in HTML
    @GetMapping("/uuid")
    public ResponseEntity<String> getUuid() {
        String htmlResponse = """
                <!DOCTYPE html>
                <html>
                <head>
                    <title>Student ID</title>
                </head>
                <body>
                    <h1>s2770263</h1>
                </body>
                </html>
                """;
        return ResponseEntity.ok(htmlResponse);
    }

    // 2. POST /valuemanager?key=keyToUse&value=valueToWrite
    @PostMapping("/valuemanager")
    public ResponseEntity<Void> writeKeyValue(@RequestParam String key, @RequestParam String value) {
        valueManagerService.saveValue(key, value);
        return ResponseEntity.ok().build(); // 返回 200，无 Body
    }

    // 3. POST /valuemanager/{key}/{value}
    @PostMapping("/valuemanager/{key}/{value}")
    public ResponseEntity<Void> writeKeyValuePath(@PathVariable String key, @PathVariable String value) {
        valueManagerService.saveValue(key, value);
        return ResponseEntity.ok().build(); // 返回 200，无 Body
    }

    // 4. DELETE /valuemanager/{key}
    @DeleteMapping("/valuemanager/{key}")
    public ResponseEntity<Void> deleteKey(@PathVariable String key) {
        boolean deleted = valueManagerService.deleteKey(key);
        if (deleted) {
            return ResponseEntity.ok().build(); // 返回 200，无 Body
        } else {
            return ResponseEntity.notFound().build(); // 返回 404，无 Body
        }
    }

    // 5. GET /valuemanager/{key}
    @GetMapping("/valuemanager/{key}")
    public ResponseEntity<String> getKeyValue(@PathVariable String key) {
        String value = valueManagerService.getValue(key);
        if (value == null) {
            return ResponseEntity.notFound().build(); // 返回 404，无 Body
        }
        return ResponseEntity.ok(value); // 返回 200，有值
    }

    // 6. GET /valuemanager - Return all key-value pairs as JSON
    @GetMapping("/valuemanager")
    public ResponseEntity<Map<String, String>> getAllKeyValues() {
        return ResponseEntity.ok(valueManagerService.getAllValues()); // 返回 200，返回 JSON 数据
    }

    // 7. POST /callservice - Call an external service
    @PostMapping("/callservice")
    public ResponseEntity<?> callExternalService(@RequestBody Map<String, String> requestBody) {
        try {
            // 从请求体中获取 externalBaseUrl 和 parameters
            String externalBaseUrl = requestBody.get("externalBaseUrl");
            String parameters = requestBody.get("parameters");

            // 验证 externalBaseUrl 和 parameters 是否为空
            if (externalBaseUrl == null || externalBaseUrl.isBlank()) {
                return ResponseEntity.badRequest().body("Invalid externalBaseUrl");
            }
            if (parameters == null) {
                parameters = ""; // 如果 parameters 为空，设置为空字符串
            }

            // 构造 URL，确保不会因为 "/" 导致拼接错误
            String url = externalBaseUrl.endsWith("/") ? externalBaseUrl : externalBaseUrl + "/";
            url += parameters.startsWith("/") ? parameters.substring(1) : parameters;

            // 使用 RestTemplate 调用外部服务
            RestTemplate restTemplate = new RestTemplate();
            ResponseEntity<byte[]> response = restTemplate.getForEntity(url, byte[].class);

            // 检查外部服务响应状态码
            if (response.getStatusCode().is2xxSuccessful()) {
                // 返回外部服务的响应数据（包括内容类型）
                return ResponseEntity
                        .status(response.getStatusCode())
                        .body(response.getBody());
            } else {
                // 外部服务响应非 2xx 状态码，返回 404
                return ResponseEntity.notFound().build();
            }
        } catch (Exception e) {
            // 捕获异常，返回 404 且无 Body
            return ResponseEntity.notFound().build();
        }
    }
}