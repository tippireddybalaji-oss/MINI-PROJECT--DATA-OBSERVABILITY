"""
config/settings.py
Centralised settings loaded from environment variables / .env file.
"""
import os
from pathlib import Path
from dotenv import load_dotenv

# Load .env from the project root (one level up from config/)
_env_path = Path(__file__).parent.parent / ".env"
if _env_path.exists():
    load_dotenv(_env_path)
else:
    load_dotenv()  # fallback: look in CWD


# ──────────────────────────────────────────────
# Supabase
# ──────────────────────────────────────────────
SUPABASE_URL: str = os.getenv("SUPABASE_URL", "")
SUPABASE_ANON_KEY: str = os.getenv("SUPABASE_ANON_KEY", "")
SUPABASE_SERVICE_ROLE_KEY: str = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "")

# ──────────────────────────────────────────────
# FastAPI
# ──────────────────────────────────────────────
API_HOST: str = os.getenv("API_HOST", "0.0.0.0")
API_PORT: int = int(os.getenv("API_PORT", "8000"))

# ──────────────────────────────────────────────
# Simulator
# ──────────────────────────────────────────────
SIMULATOR_INTERVAL_SECONDS: float = float(os.getenv("SIMULATOR_INTERVAL_SECONDS", "2"))
SIMULATOR_VEHICLE_COUNT: int = int(os.getenv("SIMULATOR_VEHICLE_COUNT", "50"))
SIMULATOR_INGEST_URL: str = os.getenv(
    "SIMULATOR_INGEST_URL", "http://localhost:8000/api/v1/ingest"
)

# ──────────────────────────────────────────────
# Processing
# ──────────────────────────────────────────────
PROCESSING_WINDOW_SECONDS: int = int(os.getenv("PROCESSING_WINDOW_SECONDS", "30"))

# ──────────────────────────────────────────────
# Pillar weights  (must sum to 1.0)
# ──────────────────────────────────────────────
WEIGHT_FRESHNESS: float = float(os.getenv("WEIGHT_FRESHNESS", "0.25"))
WEIGHT_VOLUME: float = float(os.getenv("WEIGHT_VOLUME", "0.20"))
WEIGHT_SCHEMA: float = float(os.getenv("WEIGHT_SCHEMA", "0.25"))
WEIGHT_QUALITY: float = float(os.getenv("WEIGHT_QUALITY", "0.20"))
WEIGHT_LINEAGE: float = float(os.getenv("WEIGHT_LINEAGE", "0.10"))

# ──────────────────────────────────────────────
# Freshness
# ──────────────────────────────────────────────
FRESHNESS_THRESHOLD_SECONDS: int = int(os.getenv("FRESHNESS_THRESHOLD_SECONDS", "60"))

# ──────────────────────────────────────────────
# Volume
# ──────────────────────────────────────────────
VOLUME_MIN_RECORDS: int = int(os.getenv("VOLUME_MIN_RECORDS", "10"))
VOLUME_EXPECTED_RECORDS: int = int(os.getenv("VOLUME_EXPECTED_RECORDS", "50"))

# ──────────────────────────────────────────────
# Quality / value bounds
# ──────────────────────────────────────────────
SPEED_MIN: float = float(os.getenv("SPEED_MIN", "0"))
SPEED_MAX: float = float(os.getenv("SPEED_MAX", "200"))
LATITUDE_MIN: float = float(os.getenv("LATITUDE_MIN", "-90"))
LATITUDE_MAX: float = float(os.getenv("LATITUDE_MAX", "90"))
LONGITUDE_MIN: float = float(os.getenv("LONGITUDE_MIN", "-180"))
LONGITUDE_MAX: float = float(os.getenv("LONGITUDE_MAX", "180"))

# ──────────────────────────────────────────────
# Pipeline / source identifiers
# ──────────────────────────────────────────────
PIPELINE_ID: str = "primary-pipeline"
SOURCE_ID: str = "feed-simulator"
SCHEMA_VERSION: str = "1.0"
REQUIRED_FIELDS: list[str] = ["vehicle_id", "timestamp", "speed", "latitude", "longitude"]
