package com.retrieval.indexing;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "indexer")
public record IndexerProperties(
        String topic, String deadLetterTopic, long retryIntervalMs, long retryAttempts,
        String opensearchUrl, String opensearchUsername, String opensearchPassword,
        String index, String readAlias, String writeAlias,
        String s3Endpoint, String s3Region, String s3Bucket, String s3AccessKey, String s3SecretKey,
        long maxArtifactBytes, int maxChunks, int maxContentChars, int embeddingDimension) {
    public IndexerProperties {
        if (retryIntervalMs < 0 || retryAttempts < 1 || retryAttempts > 20 || maxArtifactBytes < 1
                || maxArtifactBytes >= Integer.MAX_VALUE || maxChunks < 1 || maxContentChars < 1
                || embeddingDimension < 1 || embeddingDimension > 4096) {
            throw new IllegalArgumentException("Invalid indexer retry or size limits");
        }
    }
}
