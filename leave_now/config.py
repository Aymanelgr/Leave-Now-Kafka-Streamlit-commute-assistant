"""App settings, read once from the .env file (see .env.example)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")  # does nothing if .env is missing


def _project_path(value: str) -> str:
    """Relative paths are relative to the project folder, wherever you start Python from."""
    path = Path(value)
    return str(path if path.is_absolute() else PROJECT_ROOT / path)


def _float_or_none(name: str) -> float | None:
    value = os.getenv(name, "").strip()
    return float(value) if value else None


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    app_timezone: ZoneInfo
    safety_buffer_minutes: int
    stale_after_minutes: int
    default_travel_mode: str
    commute_source: str
    sqlite_path: str
    origin_label: str
    origin_lat: float | None
    origin_lon: float | None
    # Note: ORS_API_KEY is deliberately NOT stored here, so printing Settings never leaks it.


def load_settings() -> Settings:
    return Settings(
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        app_timezone=ZoneInfo(os.getenv("APP_TIMEZONE", "Africa/Casablanca")),
        safety_buffer_minutes=int(os.getenv("SAFETY_BUFFER_MINUTES", "10")),
        stale_after_minutes=int(os.getenv("STALE_AFTER_MINUTES", "15")),
        default_travel_mode=os.getenv("DEFAULT_TRAVEL_MODE", "car"),
        commute_source=os.getenv("COMMUTE_SOURCE", "simulator"),
        sqlite_path=_project_path(os.getenv("SQLITE_PATH", "data/leave_now.db")),
        origin_label=os.getenv("ORIGIN_LABEL", "Home"),
        origin_lat=_float_or_none("ORIGIN_LAT"),
        origin_lon=_float_or_none("ORIGIN_LON"),
    )
