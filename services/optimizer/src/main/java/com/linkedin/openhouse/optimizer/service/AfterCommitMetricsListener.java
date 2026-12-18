package com.linkedin.openhouse.optimizer.service;

import com.linkedin.openhouse.optimizer.metrics.OperationEventPublisher;
import com.linkedin.openhouse.optimizer.metrics.TableMetricsPublisher;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.TableMetricDto;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Dispatches external sink publishing strictly after the owning database transaction commits, so a
 * rolled-back transaction never emits phantom events and broker latency never holds a DB
 * connection.
 */
@Component
@RequiredArgsConstructor
class AfterCommitMetricsListener {

  private final TableMetricsPublisher tableMetricsPublisher;
  private final OperationEventPublisher operationEventPublisher;

  @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
  void onCommitted(TableMetricsCommittedEvent event) {
    tableMetricsPublisher.publish(event.getMetrics());
  }

  @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
  void onOperationEventCommitted(OperationEventDto event) {
    operationEventPublisher.publish(event);
  }

  @Value
  static class TableMetricsCommittedEvent {
    List<TableMetricDto> metrics;
  }
}
