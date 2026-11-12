"""
anomaly_detection/statistical_detector.py
Layer 5b — Statistical Anomaly Detection

Extends the rule-based detector with:
  - Z-score anomaly detection for volume trends
  - IQR (Interquartile Range) detection for quality drift
  - Rolling baseline computation from historical windows

This is what separates a production monitoring system from a
simple threshold alert: we learn what "normal" looks like from
history and flag deviations from that learned baseline.

Usage:
    detector = StatisticalAnomalyDetector()
    anomalies = detector.detect(current_metrics, history_windows)
"""
import sys
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import PIPELINE_ID

# ── Configuration ─────────────────────────────────────────────────────────────
# Minimum history windows needed before statistical detection kicks in
MIN_HISTORY_WINDOWS = 5

# Z-score threshold: values > this many std deviations are anomalies
ZSCORE_CRITICAL = 3.0   # 3σ → ~0.3% false positive rate
ZSCORE_WARNING  = 2.0   # 2σ → ~5% false positive rate

# IQR multiplier for outlier detection (Tukey fence method)
IQR_MULTIPLIER = 1.5

# Minimum coefficient of variation — below this, std dev is too small to use
MIN_CV = 0.01


class RollingBaseline:
    """
    Maintains a rolling statistical baseline from recent window metrics.
    Computes mean, std, Q1, Q3, IQR for anomaly detection.
    """

    def __init__(self, values: list[float]):
        self.values = [v for v in values if v is not None]
        self.n = len(self.values)

    def mean(self) -> float:
        if self.n == 0:
            return 0.0
        return sum(self.values) / self.n

    def std(self) -> float:
        if self.n < 2:
            return 0.0
        mu = self.mean()
        variance = sum((x - mu) ** 2 for x in self.values) / (self.n - 1)
        return math.sqrt(variance)

    def quartiles(self) -> tuple[float, float, float]:
        """Returns (Q1, median, Q3)"""
        if self.n == 0:
            return (0.0, 0.0, 0.0)
        sorted_vals = sorted(self.values)
        mid = self.n // 2
        q1 = sorted_vals[self.n // 4] if self.n >= 4 else sorted_vals[0]
        q3 = sorted_vals[(3 * self.n) // 4] if self.n >= 4 else sorted_vals[-1]
        median = sorted_vals[mid] if self.n % 2 == 1 else (sorted_vals[mid - 1] + sorted_vals[mid]) / 2
        return (q1, median, q3)

    def zscore(self, value: float) -> Optional[float]:
        """Compute Z-score of a value against this baseline."""
        mu = self.mean()
        sigma = self.std()
        # Avoid division by near-zero std
        if sigma < MIN_CV * abs(mu) + 0.001:
            return None
        return (value - mu) / sigma

    def iqr_bounds(self) -> tuple[float, float]:
        """Return (lower_fence, upper_fence) using Tukey IQR method."""
        q1, _, q3 = self.quartiles()
        iqr = q3 - q1
        lower = q1 - IQR_MULTIPLIER * iqr
        upper = q3 + IQR_MULTIPLIER * iqr
        return (lower, upper)


class StatisticalAnomalyDetector:
    """
    Statistical anomaly detector using Z-score and IQR methods.

    Requires historical pipeline_metrics rows to compute baselines.
    Falls back to no detection when insufficient history exists.
    """

    def detect(
        self,
        current_metrics: dict,
        history_windows: list[dict],
        pillar_scores: dict[str, float],
    ) -> list[dict]:
        """
        Detect statistical anomalies in the current metrics window.

        Parameters
        ----------
        current_metrics : dict
            Pipeline metrics for the current window (record_count, invalid_count, etc.)
        history_windows : list[dict]
            Previous N pipeline_metrics rows from the DB, ordered oldest-first.
        pillar_scores : dict
            Current pillar scores for context.

        Returns
        -------
        list[dict] : Anomaly dicts ready for DB INSERT
        """
        now = datetime.now(timezone.utc).isoformat()
        anomalies = []

        if len(history_windows) < MIN_HISTORY_WINDOWS:
            # Not enough history yet — skip statistical detection
            return []

        # ── Volume Anomaly (Z-score) ──────────────────────────────────────────
        historical_counts = [w.get("record_count", 0) for w in history_windows]
        baseline_volume = RollingBaseline(historical_counts)
        current_count = current_metrics.get("record_count", 0)

        z = baseline_volume.zscore(current_count)
        if z is not None:
            if z < -ZSCORE_CRITICAL:
                # Significant volume DROP
                anomalies.append(self._build_anomaly(
                    now=now,
                    atype="STATISTICAL_VOLUME_DROP",
                    pillar="volume",
                    severity="CRITICAL",
                    metric="record_count",
                    actual=float(current_count),
                    expected=baseline_volume.mean(),
                    message=(
                        f"Statistical volume anomaly: record_count={current_count} "
                        f"is {abs(z):.1f}σ BELOW the historical mean of "
                        f"{baseline_volume.mean():.1f} (std={baseline_volume.std():.1f})."
                    ),
                ))
            elif z < -ZSCORE_WARNING:
                anomalies.append(self._build_anomaly(
                    now=now,
                    atype="STATISTICAL_VOLUME_DROP",
                    pillar="volume",
                    severity="WARNING",
                    metric="record_count",
                    actual=float(current_count),
                    expected=baseline_volume.mean(),
                    message=(
                        f"Statistical volume warning: record_count={current_count} "
                        f"is {abs(z):.1f}σ below historical mean of "
                        f"{baseline_volume.mean():.1f}."
                    ),
                ))
            elif z > ZSCORE_CRITICAL:
                # Unexpected volume SPIKE (could indicate duplicate storm)
                anomalies.append(self._build_anomaly(
                    now=now,
                    atype="STATISTICAL_VOLUME_SPIKE",
                    pillar="volume",
                    severity="WARNING",
                    metric="record_count",
                    actual=float(current_count),
                    expected=baseline_volume.mean(),
                    message=(
                        f"Statistical volume spike: record_count={current_count} "
                        f"is {abs(z):.1f}σ ABOVE historical mean. "
                        f"Possible duplicate storm or load test."
                    ),
                ))

        # ── Quality Anomaly (IQR) ─────────────────────────────────────────────
        historical_invalids = [w.get("invalid_count", 0) for w in history_windows]
        baseline_quality = RollingBaseline(historical_invalids)
        current_invalids = current_metrics.get("invalid_count", 0)

        lower, upper = baseline_quality.iqr_bounds()
        if current_invalids > upper and upper > 0:
            anomalies.append(self._build_anomaly(
                now=now,
                atype="STATISTICAL_QUALITY_DRIFT",
                pillar="quality",
                severity="WARNING" if current_invalids < upper * 2 else "CRITICAL",
                metric="invalid_count",
                actual=float(current_invalids),
                expected=baseline_quality.mean(),
                message=(
                    f"Statistical quality drift: invalid_count={current_invalids} "
                    f"exceeds IQR upper fence of {upper:.1f}. "
                    f"Historical mean was {baseline_quality.mean():.1f} invalid records per window."
                ),
            ))

        # ── Latency Anomaly (Z-score) ─────────────────────────────────────────
        historical_latencies = [
            w.get("processing_latency") for w in history_windows
            if w.get("processing_latency") is not None
        ]
        if len(historical_latencies) >= MIN_HISTORY_WINDOWS:
            baseline_latency = RollingBaseline(historical_latencies)
            current_latency = current_metrics.get("processing_latency")

            if current_latency is not None:
                z_lat = baseline_latency.zscore(current_latency)
                if z_lat is not None and z_lat > ZSCORE_CRITICAL:
                    anomalies.append(self._build_anomaly(
                        now=now,
                        atype="PROCESSING_LATENCY_SPIKE",
                        pillar="quality",
                        severity="WARNING",
                        metric="processing_latency",
                        actual=current_latency,
                        expected=baseline_latency.mean(),
                        message=(
                            f"Processing latency spike: {current_latency:.1f}ms is "
                            f"{z_lat:.1f}σ above historical mean of "
                            f"{baseline_latency.mean():.1f}ms. "
                            f"Pipeline may be under load."
                        ),
                    ))

        return anomalies

    @staticmethod
    def _build_anomaly(
        now: str,
        atype: str,
        pillar: str,
        severity: str,
        metric: str,
        actual: float,
        expected: float,
        message: str,
    ) -> dict:
        return {
            "pipeline_id":    PIPELINE_ID,
            "detected_at":    now,
            "type":           atype,
            "pillar":         pillar,
            "severity":       severity,
            "metric":         metric,
            "actual_value":   round(actual, 2),
            "expected_value": round(expected, 2),
            "message":        message,
        }
