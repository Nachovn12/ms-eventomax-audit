package cl.duoc.eventomax.audit.config;

import cl.duoc.eventomax.audit.dto.KafkaEventEnvelope;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.util.Map;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "eventomax.audit.kafka.enabled", havingValue = "true")
public class AuditKafkaConfiguration {

    @Value("${eventomax.audit.kafka.concurrency:3}")
    private int concurrency = 3;

    @Value("${eventomax.audit.kafka.timeline-concurrency:3}")
    private int timelineConcurrency = 3;

    @Value("${eventomax.audit.kafka.retry-concurrency:1}")
    private int retryConcurrency = 1;

    @PostConstruct
    void validateConfiguration() {
        validatePositiveConcurrency("eventomax.audit.kafka.concurrency (AUDIT_KAFKA_CONCURRENCY)", concurrency);
        validatePositiveConcurrency("eventomax.audit.kafka.timeline-concurrency (AUDIT_TIMELINE_KAFKA_CONCURRENCY)", timelineConcurrency);
        validatePositiveConcurrency("eventomax.audit.kafka.retry-concurrency (AUDIT_RETRY_KAFKA_CONCURRENCY)", retryConcurrency);
    }

    static void validatePositiveConcurrency(String propertyName, int value) {
        if (value < 1) {
            throw new IllegalArgumentException(propertyName + " debe ser mayor o igual a 1, recibido: " + value);
        }
    }

    @Bean
    DefaultKafkaProducerFactory<String, Object> auditProducerFactory(KafkaProperties kafkaProperties) {
        var properties = kafkaProperties.buildProducerProperties();
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        var json = new JacksonJsonSerializer<KafkaEventEnvelope>();
        json.setAddTypeInfo(false);

        return new DefaultKafkaProducerFactory<>(properties, new StringSerializer(),
                new DelegatingByTypeSerializer(Map.of(
                        byte[].class, new ByteArraySerializer(),
                        KafkaEventEnvelope.class, json)));
    }

    @Bean
    KafkaTemplate<String, Object> auditRetryKafkaTemplate(DefaultKafkaProducerFactory<String, Object> factory) {
        return new KafkaTemplate<>(factory);
    }
}
