# Settings. The defaults match docker-compose.yml, and each one can be changed with an environment variable.

import os
from pathlib import Path

ROOT = Path(os.environ.get("KAFKA_OPS_HOME", Path(__file__).resolve().parents[2]))
LOCAL = ROOT / ".local"
RUNBOOKS = ROOT / "runbooks"

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:29092,127.0.0.1:39092,127.0.0.1:49092")
PROMETHEUS = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:9090")
DATABASE = os.environ.get("DATABASE_URL", "postgresql://ops:ops@127.0.0.1:5433/ops")

BROKERS = [1, 2, 3]
LAG_LIMIT = 300  # messages
DISK_LIMIT = 80  # percent

GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "")
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.5-flash-lite")
