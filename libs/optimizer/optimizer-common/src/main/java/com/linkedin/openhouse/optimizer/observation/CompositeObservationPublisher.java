package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Collections;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.lang.Nullable;

/**
 * Fans out post-commit observation publications to every registered external {@link
 * ObservationSink} bean (e.g. Kafka). Each sink is isolated so a failure in one sink never blocks
 * sibling sinks or fails the caller; failures are logged at {@code ERROR} and metered via
 * Micrometer counters so broken sinks are alertable.
 */
@Slf4j
public class CompositeObservationPublisher implements ObservationPublisher {

  static final String METRIC_SINK_ERRORS = "optimizer.observation.sink.errors";
  static final String METRIC_SINK_DROPPED = "optimizer.observation.sink.dropped";

  private final List<ObservationSink> sinks;
  @Nullable private final MeterRegistry meterRegistry;

  public CompositeObservationPublisher(List<ObservationSink> sinks) {
    this(sinks, null);
  }

  public CompositeObservationPublisher(
      List<ObservationSink> sinks, @Nullable MeterRegistry meterRegistry) {
    this.sinks = sinks == null ? Collections.emptyList() : List.copyOf(sinks);
    this.meterRegistry = meterRegistry;
  }

  @Override
  public void publish(List<TableObservationDto> observations) {
    if (observations == null || observations.isEmpty() || sinks.isEmpty()) {
      return;
    }
    List<TableObservationDto> immutable = List.copyOf(observations);
    for (ObservationSink sink : sinks) {
      try {
        sink.publish(immutable);
      } catch (RuntimeException e) {
        String sinkName = sink.getClass().getSimpleName();
        if (meterRegistry != null) {
          meterRegistry.counter(METRIC_SINK_ERRORS, "sink", sinkName).increment();
          meterRegistry.counter(METRIC_SINK_DROPPED, "sink", sinkName).increment(immutable.size());
        }
        log.error(
            "ObservationSink {} failed to publish {} observation(s); continuing",
            sinkName,
            immutable.size(),
            e);
      }
    }
  }
}
