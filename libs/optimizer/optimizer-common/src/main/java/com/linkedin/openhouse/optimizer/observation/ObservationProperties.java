package com.linkedin.openhouse.optimizer.observation;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties for optimizer table-maintenance observations ({@code
 * optimizer.observations.*}). Holds only deployment-tunable knobs; metric definitions live in code
 * as {@link ObservationMetricSpec} beans.
 */
@Data
@ConfigurationProperties(prefix = "optimizer.observations")
public class ObservationProperties {

  /** Settings for the periodic Micrometer/MDM observation exporter. */
  private Exporter exporter = new Exporter();

  /**
   * Optional per-{@code (source, metric)} numeric overrides for {@code threshold} and {@code
   * freshnessWindowMs}. Unspecified entries fall back to each {@link ObservationMetricSpec}'s code
   * defaults.
   */
  private Map<String, Map<String, ThresholdOverride>> thresholds = new HashMap<>();

  /** Resolve the effective threshold for {@code spec}, applying any configured override. */
  public Double resolveThreshold(ObservationMetricSpec spec) {
    ThresholdOverride override = overrideFor(spec);
    if (override != null && override.getThreshold() != null) {
      return override.getThreshold();
    }
    return spec.getDefaultThreshold();
  }

  /** Resolve the effective freshness window in ms for {@code spec}, applying any override. */
  public long resolveFreshnessWindowMs(ObservationMetricSpec spec) {
    ThresholdOverride override = overrideFor(spec);
    if (override != null && override.getFreshnessWindowMs() != null) {
      return override.getFreshnessWindowMs();
    }
    return spec.getDefaultFreshnessWindowMs();
  }

  private ThresholdOverride overrideFor(ObservationMetricSpec spec) {
    if (thresholds == null || spec == null) {
      return null;
    }
    Map<String, ThresholdOverride> byMetric = thresholds.get(spec.getSource());
    return byMetric != null ? byMetric.get(spec.getMetric()) : null;
  }

  @Data
  public static class Exporter {
    /** Whether the periodic Micrometer/MDM exporter runs in this process. */
    private boolean enabled = true;

    /** Export cadence in milliseconds (default 5 minutes). */
    private long intervalMs = Duration.ofMinutes(5).toMillis();
  }

  @Data
  public static class ThresholdOverride {
    /** Optional override for the spec's good/bad threshold. */
    private Double threshold;

    /** Optional override for the spec's freshness window in milliseconds. */
    private Long freshnessWindowMs;
  }
}
