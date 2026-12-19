package com.retrieval.indexing;

import java.net.URI;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

@Configuration
class S3Configuration {
    @Bean
    S3Client s3Client(IndexerProperties p) {
        return S3Client.builder().endpointOverride(URI.create(p.s3Endpoint()))
                .region(Region.of(p.s3Region()))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(p.s3AccessKey(), p.s3SecretKey())))
                .forcePathStyle(true).build();
    }
}

@Component
class ArtifactStore {
    private final S3Client s3;
    private final IndexerProperties properties;
    ArtifactStore(S3Client s3, IndexerProperties properties) {
        this.s3 = s3;
        this.properties = properties;
    }

    byte[] get(String key) throws Exception {
        try (ResponseInputStream<GetObjectResponse> stream = s3.getObject(
                GetObjectRequest.builder().bucket(properties.s3Bucket()).key(key).build())) {
            if (stream.response().contentLength() > properties.maxArtifactBytes()) {
                throw new IllegalArgumentException("Artifact exceeds size limit");
            }
            byte[] data = stream.readNBytes(Math.toIntExact(properties.maxArtifactBytes() + 1));
            if (data.length > properties.maxArtifactBytes()) throw new IllegalArgumentException("Artifact exceeds size limit");
            return data;
        }
    }
}
