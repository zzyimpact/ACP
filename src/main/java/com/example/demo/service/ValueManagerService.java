package com.example.demo.service;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.springframework.stereotype.Service;

@Service
public class ValueManagerService {

    private final Map<String, String> keyValueStore = new HashMap<>();

    // Save or update a key-value pair
    public void saveValue(String key, String value) {
        keyValueStore.put(key, value);
    }

    // Delete a key
    public boolean deleteKey(String key) {
        return keyValueStore.remove(key) != null;
    }

    // Get a value by key
    public String getValue(String key) {
        return keyValueStore.get(key);
    }

    // Get all key-value pairs
    public Map<String, String> getAllValues() {
        return Collections.unmodifiableMap(keyValueStore);
    }
}