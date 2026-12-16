"""Collect one completed UTC day; the regular batch DAG owns DQ/publication."""

import json
import os
from datetime import date
from pathlib import Path

from .batch import BatchStore, load_calendar
from .config import Settings
from .explorer_collection import collect_completed_day


def main():
    if os.getenv("DOTAPULSE_BATCH_NETWORK_ENABLED", "false").lower() not in ("true", "1", "yes"):
        print(json.dumps({"status": "disabled"}))
        return
    utc_day = date.fromisoformat(os.environ["DOTAPULSE_COLLECTION_UTC_DAY"]).isoformat()
    artifact_dir = Path(os.getenv("DOTAPULSE_BATCH_ARTIFACT_DIR", "/data/batch"))
    directory = artifact_dir / "explorer_days" / utc_day
    summary = collect_completed_day(directory, utc_day, max_requests=3)
    if summary["successful_days"] != 1:
        raise RuntimeError("completed-day collection unavailable; bounded receipts preserved")
    store = BatchStore(
        Settings.from_env().database_url,
        artifact_dir=artifact_dir,
        calendar=load_calendar(os.getenv("DOTAPULSE_PATCH_CALENDAR")),
    )
    store.initialize()
    result = store.import_directory(directory)
    print(
        json.dumps(
            {
                "day": utc_day,
                "collection": summary,
                "import": result,
                "publication": "pending_regular_batch_dbt_validation",
            }
        )
    )


if __name__ == "__main__":
    main()
