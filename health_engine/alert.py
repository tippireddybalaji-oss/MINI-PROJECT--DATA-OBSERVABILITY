"""
health_engine/alert.py
Layer 6b — Alert Engine

Creates alert rows from anomaly dicts.
Severity is inherited from the anomaly.
"""
from datetime import datetime, timezone


class AlertEngine:
    def create_alert(self, anomaly: dict) -> dict:
        """
        Build an alert dict ready to INSERT into the 'alerts' table.
        """
        return {
            "anomaly_id":      None,        # filled in by processor after anomaly insert
            "created_at":      datetime.now(timezone.utc).isoformat(),
            "severity":        anomaly.get("severity", "INFO"),
            "status":          "OPEN",
            "message":         anomaly.get("message", ""),
            "acknowledged_at": None,
        }
