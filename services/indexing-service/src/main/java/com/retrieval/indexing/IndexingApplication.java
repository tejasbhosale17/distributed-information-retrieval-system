package com.retrieval.indexing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
@EnableConfigurationProperties(IndexerProperties.class)
public class IndexingApplication {
    public static void main(String[] args) {
        SpringApplication.run(IndexingApplication.class, args);
    }
}
