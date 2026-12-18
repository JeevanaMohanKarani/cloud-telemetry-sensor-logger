# Cloud Telemetry & Sensor Logger

IoT microcontroller telemetry ingestion pipeline that streams sensor parameters (`temperature_c`, `humidity_pct`, `pressure_hpa`, `battery_v`) into structured SQLite/JSONL storage with automated threshold and statistical anomaly alerting.

## Features
- Multi-device simulated microcontroller telemetry stream
- Threshold + rolling Z-score anomaly detection
- Persistent SQLite database (`data/telemetry.db`) and JSON alert log (`data/alerts.json`)
- Zero external dependencies (Python standard library)

## Quick Start
```bash
python telemetry_logger.py
python -m unittest discover -s tests -v
```
