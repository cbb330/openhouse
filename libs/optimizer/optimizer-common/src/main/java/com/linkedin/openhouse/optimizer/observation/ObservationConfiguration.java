package com.linkedin.openhouse.optimizer.observation;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring Boot wiring for the external observation fan-out pipeline.
 *
 * <p>Current-state persistence to {@code table_observations} runs inside the optimizer service's
 * database transaction. Deployments add external post-commit sinks (e.g. LinkedIn Kafka) simply by
 * registering {@link ObservationSink} or {@link OperationEventSink} beans — no bean-name convention
 * is required, and the composite publishers automatically fan out to every registered sink.
 */
@Configuration
public class ObservationConfiguration {

  @Bean
  @ConditionalOnMissingBean(ObservationPublisher.class)
  public ObservationPublisher observationPublisher(
      ObjectProvider<ObservationSink> sinks, ObjectProvider<MeterRegistry> meterRegistry) {
    return new CompositeObservationPublisher(
        sinks.orderedStream().collect(Collectors.toList()), meterRegistry.getIfAvailable());
  }
}
