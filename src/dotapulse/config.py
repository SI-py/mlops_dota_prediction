import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = "postgresql://pulse:pulse_local@postgres:5432/pulse"
    kafka_bootstrap: str = "kafka:9092"
    api_url: str = "http://api:8000"
    api_port: int = 8800
    model_path: str = "artifacts/bootstrap_model.json"
    steam_key_file: str = "/run/secrets/steam_web_api_key"
    source_url: str = "https://api.opendota.com/api"
    poll_seconds: float = 60.0
    stale_seconds: int = 180
    max_live_matches: int = 5
    live_enabled: bool = True
    daily_budget: int = 1800
    minute_budget: int = 20
    max_pending: int = 10000
    calendar_path: str = "artifacts/patch_calendar.json"

    @classmethod
    def from_env(cls):
        defaults = cls()
        values = {}
        for name, old in vars(defaults).items():
            value = os.getenv("DOTAPULSE_" + name.upper())
            if value is not None:
                values[name] = (
                    value.lower() in ("true", "1", "yes")
                    if isinstance(old, bool)
                    else type(old)(value)
                )
        result = cls(**values)
        if result.poll_seconds < 60 or not 1 <= result.max_live_matches <= 20:
            raise ValueError("poll_seconds must be >=60; max_live_matches must be 1..20")
        if (
            min(result.daily_budget, result.minute_budget, result.stale_seconds, result.max_pending)
            <= 0
        ):
            raise ValueError("budgets and limits must be positive")
        return result
