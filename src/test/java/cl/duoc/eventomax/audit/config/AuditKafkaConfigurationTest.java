package cl.duoc.eventomax.audit.config;

import cl.duoc.eventomax.audit.consumer.ProductionEventConsumer;
import cl.duoc.eventomax.audit.consumer.TimelineEventConsumer;
import cl.duoc.eventomax.audit.dto.KafkaEventEnvelope;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class AuditKafkaConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestKafkaPropsConfig.class, AuditKafkaConfiguration.class);

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(KafkaProperties.class)
    static class TestKafkaPropsConfig {
    }

    @Test
    void defaultConcurrencyValuesAreThreeThreeAndOne() {
        var config = new AuditKafkaConfiguration();
        config.validateConfiguration();

        assertThat(ReflectionTestUtils.getField(config, "concurrency")).isEqualTo(3);
        assertThat(ReflectionTestUtils.getField(config, "timelineConcurrency")).isEqualTo(3);
        assertThat(ReflectionTestUtils.getField(config, "retryConcurrency")).isEqualTo(1);
    }

    @Test
    void contextLoadsWithDefaultAndCustomPositiveConcurrencies() {
        contextRunner
                .withPropertyValues("eventomax.audit.kafka.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AuditKafkaConfiguration.class);
                    var config = context.getBean(AuditKafkaConfiguration.class);
                    assertThat(ReflectionTestUtils.getField(config, "concurrency")).isEqualTo(3);
                    assertThat(ReflectionTestUtils.getField(config, "timelineConcurrency")).isEqualTo(3);
                    assertThat(ReflectionTestUtils.getField(config, "retryConcurrency")).isEqualTo(1);
                });

        contextRunner
                .withPropertyValues(
                        "eventomax.audit.kafka.enabled=true",
                        "eventomax.audit.kafka.concurrency=2",
                        "eventomax.audit.kafka.timeline-concurrency=1",
                        "eventomax.audit.kafka.retry-concurrency=2")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    var config = context.getBean(AuditKafkaConfiguration.class);
                    assertThat(ReflectionTestUtils.getField(config, "concurrency")).isEqualTo(2);
                    assertThat(ReflectionTestUtils.getField(config, "timelineConcurrency")).isEqualTo(1);
                    assertThat(ReflectionTestUtils.getField(config, "retryConcurrency")).isEqualTo(2);
                });
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, -5})
    void rejectsZeroOrNegativeConcurrencyValues(int invalidValue) {
        for (String property : new String[]{
                "eventomax.audit.kafka.concurrency",
                "eventomax.audit.kafka.timeline-concurrency",
                "eventomax.audit.kafka.retry-concurrency"
        }) {
            contextRunner
                    .withPropertyValues(
                            "eventomax.audit.kafka.enabled=true",
                            property + "=" + invalidValue)
                    .run(context -> {
                        assertThat(context).hasFailed();
                        assertThat(context.getStartupFailure())
                                .hasRootCauseInstanceOf(IllegalArgumentException.class);
                    });
        }

        assertThatIllegalArgumentException().isThrownBy(
                () -> AuditKafkaConfiguration.validatePositiveConcurrency("test", invalidValue));
    }

    @Test
    void consumersDeclareIndependentConcurrencyAndControlledRetryConcurrency() throws Exception {
        Method consumeMethod = ProductionEventConsumer.class.getMethod("consume", KafkaEventEnvelope.class, String.class);
        KafkaListener mainListener = consumeMethod.getAnnotation(KafkaListener.class);
        RetryableTopic retryableTopic = consumeMethod.getAnnotation(RetryableTopic.class);

        assertThat(mainListener).isNotNull();
        assertThat(mainListener.concurrency()).isEqualTo("${eventomax.audit.kafka.concurrency:3}");

        assertThat(retryableTopic).isNotNull();
        assertThat(retryableTopic.concurrency()).isEqualTo("${eventomax.audit.kafka.retry-concurrency:1}");
        assertThat(retryableTopic.autoStartDltHandler()).isEqualTo("false");

        Method timelineMethod = TimelineEventConsumer.class.getMethod(
                "consumeTimeline", KafkaEventEnvelope.class, String.class, String.class);
        KafkaListener timelineListener = timelineMethod.getAnnotation(KafkaListener.class);

        assertThat(timelineListener).isNotNull();
        assertThat(timelineListener.concurrency()).isEqualTo("${eventomax.audit.kafka.timeline-concurrency:3}");
    }
}
