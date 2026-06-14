import json
import time
from datetime import timedelta

import pandas as pd

from src import config


def patient_for(index, pool_size):
    return index % pool_size + 1


def round_for(index, pool_size, readings_per_window):
    return (index // pool_size) // readings_per_window


def build_records(heart_rates, pool_size, readings_per_window, base_time, window_seconds):
    records = []
    for i, hr in enumerate(heart_rates):
        rnd = round_for(i, pool_size, readings_per_window)
        offset = (i // pool_size) % readings_per_window
        event_time = base_time + timedelta(seconds=rnd * window_seconds + offset)
        records.append(
            {
                "event_time": event_time.isoformat(),
                "patient_id": patient_for(i, pool_size),
                "hr_bpm": int(hr),
            }
        )
    return records


def main():
    df = pd.read_excel(config.SOURCE_XLSX)
    heart_rates = df["Heart Rate (bpm)"].tolist()
    records = build_records(
        heart_rates,
        config.POOL_SIZE,
        config.READINGS_PER_WINDOW,
        config.BASE_TIME,
        config.WINDOW_SECONDS,
    )

    config.STREAM_IN_DIR.mkdir(parents=True, exist_ok=True)

    by_round = {}
    for rec in records:
        by_round.setdefault(rec["event_time"][:16], []).append(rec)

    for batch_no, key in enumerate(sorted(by_round)):
        path = config.STREAM_IN_DIR / f"batch_{batch_no:05d}.json"
        with path.open("w") as fh:
            for rec in by_round[key]:
                fh.write(json.dumps(rec) + "\n")
        print(f"wrote {path.name} ({len(by_round[key])} rows)")
        time.sleep(config.WRITE_INTERVAL_SEC)


if __name__ == "__main__":
    main()
