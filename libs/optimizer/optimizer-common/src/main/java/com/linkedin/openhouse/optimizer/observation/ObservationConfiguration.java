package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.db.OperationType;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring Boot wiring for the external observation / operation-event fan-out pipeline and
 * code-registered metric specs.
 *
 * <p>Current-state persistence to {@code table_observations} runs inside the optimizer service's
 * database transaction. Deployments add external post-commit sinks (e.g. LinkedIn Kafka) simply by
 * registering {@link ObservationSink} or {@link OperationEventSink} beans — no bean-name convention
 * is required, and the composite publishers automatically fan out to every registered sink.
 */
@Configuration
@EnableConfigurationProperties(ObservationProperties.class)
public class ObservationConfiguration {

  @Bean
  @ConditionalOnMissingBean(ObservationPublisher.class)
  public ObservationPublisher observationPublisher(
      ObjectProvider<ObservationSink> sinks, ObjectProvider<MeterRegistry> meterRegistry) {
    return new CompositeObservationPublisher(
        sinks.orderedStream().collect(Collectors.toList()), meterRegistry.getIfAvailable());
  }

  @Bean
  @ConditionalOnMissingBean(OperationEventPublisher.class)
  public OperationEventPublisher operationEventPublisher(
      ObjectProvider<OperationEventSink> sinks, ObjectProvider<MeterRegistry> meterRegistry) {
    return new CompositeOperationEventPublisher(
        sinks.orderedStream().collect(Collectors.toList()), meterRegistry.getIfAvailable());
  }

  @Bean
  public ObservationMetricSpec statsDueAtSpec() {
    long dayMs = Duration.ofHours(24).toMillis();
    return ObservationMetricSpec.ageBuckets(
        OperationType.TABLE_STATS_COLLECTION, ObservationMetrics.DUE_AT, dayMs);
  }

  @Bean
  public ObservationMetricSpec ofdDueAtSpec() {
    long threeDaysMs = Duration.ofHours(72).toMillis();
    return ObservationMetricSpec.ageBuckets(
        OperationType.ORPHAN_FILES_DELETION, ObservationMetrics.DUE_AT, threeDaysMs);
  }

  @Bean
  public ObservationMetricSpec ofdDueBytesSpec() {
    long threeDaysMs = Duration.ofHours(72).toMillis();
    return ObservationMetricSpec.aggregateOnly(
        OperationType.ORPHAN_FILES_DELETION, ObservationMetrics.DUE_BYTES, threeDaysMs);
  }
}
