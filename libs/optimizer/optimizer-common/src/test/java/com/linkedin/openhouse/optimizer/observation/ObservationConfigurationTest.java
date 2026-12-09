package com.linkedin.openhouse.optimizer.observation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class ObservationConfigurationTest {

  private final ApplicationContextRunner contextRunner =
      new ApplicationContextRunner().withUserConfiguration(ObservationConfiguration.class);

  @Test
  void defaultConfigRegistersSafeNoOpPublisherWithNoExternalSinks() {
    contextRunner.run(
        context -> {
          assertThat(context).hasSingleBean(ObservationPublisher.class);
          assertThat(context).doesNotHaveBean(ObservationSink.class);
          context
              .getBean(ObservationPublisher.class)
              .publish(
                  List.of(
                      TableObservationDto.builder()
                          .cluster("holdem")
                          .tableUuid("u1")
                          .databaseName("db1")
                          .tableName("t1")
                          .source(OperationTypeDto.TABLE_STATS_COLLECTION.name())
                          .observedAt(Instant.now())
                          .metric(ObservationMetrics.DUE_AT)
                          .value(null)
                          .unit(ObservationMetrics.UNIT_EPOCH_MS)
                          .build()));
        });
  }

  @Test
  void customSinkBeanIsAutoDiscoveredAndWiredWithMeterRegistry() {
    List<TableObservationDto> captured = new ArrayList<>();
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    contextRunner
        .withBean(MeterRegistry.class, () -> registry)
        .withBean("customKafkaSink", ObservationSink.class, () -> captured::addAll)
        .run(
            context -> {
              assertThat(context.getBeansOfType(ObservationSink.class)).hasSize(1);
              TableObservationDto obs =
                  TableObservationDto.builder()
                      .cluster("war")
                      .tableUuid("u1")
                      .databaseName("db1")
                      .tableName("t1")
                      .source(OperationTypeDto.ORPHAN_FILES_DELETION.name())
                      .observedAt(Instant.now())
                      .metric(ObservationMetrics.DUE_BYTES)
                      .value(1024.0)
                      .unit(ObservationMetrics.UNIT_BYTES)
                      .build();
              context.getBean(ObservationPublisher.class).publish(List.of(obs));
              assertThat(captured).containsExactly(obs);
            });
  }

  @Test
  void customPublisherBeanReplacesDefault() {
    ObservationPublisher custom = mock(ObservationPublisher.class);
    contextRunner
        .withBean("deploymentPublisher", ObservationPublisher.class, () -> custom)
        .run(
            context -> {
              assertThat(context).hasSingleBean(ObservationPublisher.class);
              assertThat(context.getBean(ObservationPublisher.class)).isSameAs(custom);
            });
  }
}
