package com.linkedin.openhouse.optimizer.observation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class CompositeObservationPublisherTest {

  private static TableObservationDto sampleObservation() {
    return TableObservationDto.builder()
        .tableUuid("uuid-1")
        .databaseName("db1")
        .tableName("tbl1")
        .source(OperationTypeDto.ORPHAN_FILES_DELETION.name())
        .observedAt(Instant.parse("2026-12-08T00:00:00Z"))
        .metric(ObservationMetrics.DUE_AT)
        .value(null)
        .unit(ObservationMetrics.UNIT_EPOCH_MS)
        .jobId("job-1")
        .build();
  }

  @Test
  void publish_fansOutToAllSinks() {
    List<TableObservationDto> dbReceived = new ArrayList<>();
    List<TableObservationDto> kafkaReceived = new ArrayList<>();
    ObservationSink dbSink = dbReceived::addAll;
    ObservationSink kafkaSink = kafkaReceived::addAll;

    CompositeObservationPublisher publisher =
        new CompositeObservationPublisher(List.of(dbSink, kafkaSink));
    TableObservationDto obs = sampleObservation();

    publisher.publish(List.of(obs));

    assertThat(dbReceived).containsExactly(obs);
    assertThat(kafkaReceived).containsExactly(obs);
  }

  @Test
  void publish_isolatesFailingSinkAndMetersErrors() {
    ObservationSink failingSink = mock(ObservationSink.class);
    ObservationSink healthySink = mock(ObservationSink.class);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    List<TableObservationDto> batch = List.of(sampleObservation(), sampleObservation());
    doThrow(new RuntimeException("kafka down")).when(failingSink).publish(batch);

    CompositeObservationPublisher publisher =
        new CompositeObservationPublisher(List.of(failingSink, healthySink), registry);

    publisher.publish(batch);

    verify(failingSink).publish(batch);
    verify(healthySink).publish(batch);
    String sinkName = failingSink.getClass().getSimpleName();
    assertThat(
            registry
                .counter(CompositeObservationPublisher.METRIC_SINK_ERRORS, "sink", sinkName)
                .count())
        .isEqualTo(1.0);
    assertThat(
            registry
                .counter(CompositeObservationPublisher.METRIC_SINK_DROPPED, "sink", sinkName)
                .count())
        .isEqualTo(2.0);
  }

  @Test
  void publish_emptyOrNull_noOp() {
    ObservationSink sink = mock(ObservationSink.class);
    CompositeObservationPublisher publisher = new CompositeObservationPublisher(List.of(sink));

    publisher.publish(null);
    publisher.publish(Collections.emptyList());

    verifyNoInteractions(sink);
  }
}
