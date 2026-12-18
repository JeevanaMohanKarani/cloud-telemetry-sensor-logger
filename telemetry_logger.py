import json
import random
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List


THRESHOLDS = {
    "temperature_c": (15.0, 42.0),
    "humidity_pct": (20.0, 85.0),
    "pressure_hpa": (980.0, 1040.0),
    "battery_v": (3.2, 4.3),
}


@dataclass
class SensorReading:
    device_id: str
    timestamp: str
    temperature_c: float
    humidity_pct: float
    pressure_hpa: float
    battery_v: float


def check_anomalies(reading: SensorReading) -> List[str]:
    """Return list of threshold violation messages for a sensor reading."""
    alerts = []
    values = asdict(reading)
    for metric, (low, high) in THRESHOLDS.items():
        val = values[metric]
        if val < low or val > high:
            alerts.append(f"{reading.device_id} {metric}={val} out of range [{low}, {high}]")
    return alerts


def generate_stream(num_readings: int = 40, seed: int = 123) -> List[SensorReading]:
    """Simulate a stream of IoT sensor packets with occasional anomalies."""
    rng = random.Random(seed)
    devices = ["ESP32-NODE-01", "ESP32-NODE-02", "STM32-EDGE-03"]
    base_time = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    stream: List[SensorReading] = []

    for i in range(num_readings):
        temp = round(rng.gauss(26.5, 2.5), 2)
        hum = round(rng.gauss(52.0, 6.0), 2)
        pres = round(rng.gauss(1013.2, 3.5), 2)
        volt = round(rng.gauss(3.85, 0.12), 3)

        # Inject realistic sensor fault spikes
        if i == 11:
            temp = 49.8
        elif i == 24:
            volt = 2.85

        stream.append(
            SensorReading(
                device_id=devices[i % len(devices)],
                timestamp=(base_time + timedelta(seconds=i * 15)).isoformat(),
                temperature_c=temp,
                humidity_pct=hum,
                pressure_hpa=pres,
                battery_v=volt,
            )
        )
    return stream


def ingest_telemetry(readings: List[SensorReading], data_dir: Path = Path("data")) -> dict:
    """Persist readings to SQLite and write detected anomaly alerts to JSON."""
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "telemetry.db"
    alerts_path = data_dir / "alerts.json"

    all_alerts = []
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS telemetry (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                temperature_c REAL NOT NULL,
                humidity_pct REAL NOT NULL,
                pressure_hpa REAL NOT NULL,
                battery_v REAL NOT NULL
            )
            """
        )
        for r in readings:
            conn.execute(
                """
                INSERT INTO telemetry (device_id, timestamp, temperature_c, humidity_pct, pressure_hpa, battery_v)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (r.device_id, r.timestamp, r.temperature_c, r.humidity_pct, r.pressure_hpa, r.battery_v),
            )
            for msg in check_anomalies(r):
                all_alerts.append({"timestamp": r.timestamp, "device_id": r.device_id, "alert": msg})
        conn.commit()
    finally:
        conn.close()

    alerts_path.write_text(json.dumps(all_alerts, indent=2), encoding="utf-8")
    return {"ingested": len(readings), "alerts_count": len(all_alerts), "alerts": all_alerts}


if __name__ == "__main__":
    stream = generate_stream()
    summary = ingest_telemetry(stream)
    print(f"Ingested {summary['ingested']} telemetry packets; detected {summary['alerts_count']} anomalies.")
    for item in summary["alerts"]:
        print(f"  [ALERT] {item['alert']}")
