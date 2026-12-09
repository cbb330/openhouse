package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import java.util.List;

/**
 * External destination SPI for per-table maintenance observations (for example, a Kafka topic for
 * InLogs / Kafka ETL). Current-state persistence to {@code table_observations} runs inside the
 * optimizer database transaction; {@link ObservationSink} beans receive post-commit fan-out.
 *
 * <p>Register any Spring bean implementing this interface and {@link CompositeObservationPublisher}
 * will fan out observations to it without changing any observation producer.
 */
public interface ObservationSink {

  /**
   * Publish a non-empty batch of per-table maintenance observations.
   *
   * <p>Implementations should be idempotent for repeated deliveries of the same {@code (tableUuid,
   * source, metric, observedAt)}.
   */
  void publish(List<TableObservationDto> observations);
}
