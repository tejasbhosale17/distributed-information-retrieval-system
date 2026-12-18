package com.retrieval.platform.ingestion;

public interface ObjectStorage {
    void put(String key, byte[] bytes, String contentType);
}
