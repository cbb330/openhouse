package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import java.util.List;

/**
 * Sink-agnostic entry point for fanning out per-table maintenance observations to external
 * post-commit sinks (e.g. Kafka) from any observation producer.
 */
public interface ObservationPublisher {

  /** Publish observations to all configured {@link ObservationSink}s. */
  void publish(List<TableObservationDto> observations);
}
