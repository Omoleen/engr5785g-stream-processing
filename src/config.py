from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
SOURCE_XLSX = DATA_DIR / "patients_data_with_alerts.xlsx"
STREAM_IN_DIR = DATA_DIR / "stream_in"
ELEVATED_DIR = DATA_DIR / "elevated"
CHECKPOINT_ELEVATED_DIR = DATA_DIR / "checkpoint_elevated"
CHECKPOINT_ALERTS_DIR = DATA_DIR / "checkpoint_alerts"

HR_THRESHOLD = 100
WINDOW_DURATION = "2 minutes"
WATERMARK_DELAY = "4 minutes"
WINDOW_SECONDS = 120

POOL_SIZE = 50
READINGS_PER_WINDOW = 4

BASE_TIME = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
WRITE_INTERVAL_SEC = 0.2
