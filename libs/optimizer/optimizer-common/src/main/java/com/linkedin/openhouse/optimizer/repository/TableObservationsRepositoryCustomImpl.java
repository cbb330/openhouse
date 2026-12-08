package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
import java.sql.Timestamp;
import java.util.List;
import javax.persistence.EntityManager;
import javax.persistence.PersistenceContext;
import javax.persistence.Query;
import org.hibernate.jpa.TypedParameterValue;
import org.hibernate.type.StandardBasicTypes;
import org.springframework.transaction.annotation.Transactional;

/**
 * Custom fragment implementing atomic multi-row {@code INSERT ... ON DUPLICATE KEY UPDATE} for
 * {@link TableObservationsRepository}.
 */
public class TableObservationsRepositoryCustomImpl implements TableObservationsRepositoryCustom {

  private static final int MAX_BATCH_SIZE = 500;

  private static final String INSERT_PREFIX =
      "INSERT INTO table_observations "
          + "(table_uuid, source, metric, database_name, table_name, value, unit, observed_at, job_id) "
          + "VALUES ";

  private static final String ROW_PLACEHOLDER = "(?, ?, ?, ?, ?, ?, ?, ?, ?)";

  private static final String ON_DUPLICATE_SUFFIX =
      " ON DUPLICATE KEY UPDATE "
          + "database_name = VALUES(database_name), "
          + "table_name = VALUES(table_name), "
          + "value = VALUES(value), "
          + "unit = VALUES(unit), "
          + "observed_at = VALUES(observed_at), "
          + "job_id = VALUES(job_id)";

  @PersistenceContext private EntityManager entityManager;

  @Override
  @Transactional
  public void upsertAll(List<TableObservationsRow> rows) {
    if (rows == null || rows.isEmpty()) {
      return;
    }
    for (int start = 0; start < rows.size(); start += MAX_BATCH_SIZE) {
      int end = Math.min(start + MAX_BATCH_SIZE, rows.size());
      executeBatch(rows.subList(start, end));
    }
    entityManager.clear();
  }

  private void executeBatch(List<TableObservationsRow> batch) {
    StringBuilder sql =
        new StringBuilder(
            INSERT_PREFIX.length()
                + batch.size() * (ROW_PLACEHOLDER.length() + 2)
                + ON_DUPLICATE_SUFFIX.length());
    sql.append(INSERT_PREFIX);
    for (int i = 0; i < batch.size(); i++) {
      if (i > 0) {
        sql.append(", ");
      }
      sql.append(ROW_PLACEHOLDER);
    }
    sql.append(ON_DUPLICATE_SUFFIX);

    Query query = entityManager.createNativeQuery(sql.toString());
    int paramIdx = 1;
    for (TableObservationsRow row : batch) {
      query.setParameter(paramIdx++, row.getTableUuid());
      query.setParameter(paramIdx++, row.getSource());
      query.setParameter(paramIdx++, row.getMetric());
      query.setParameter(paramIdx++, row.getDatabaseName());
      query.setParameter(paramIdx++, row.getTableName());
      query.setParameter(
          paramIdx++, new TypedParameterValue(StandardBasicTypes.DOUBLE, row.getValue()));
      query.setParameter(paramIdx++, row.getUnit());
      query.setParameter(paramIdx++, Timestamp.from(row.getObservedAt()));
      query.setParameter(
          paramIdx++, new TypedParameterValue(StandardBasicTypes.STRING, row.getJobId()));
    }
    query.executeUpdate();
  }
}
