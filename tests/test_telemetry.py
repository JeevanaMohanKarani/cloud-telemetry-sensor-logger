import sqlite3
import tempfile
import unittest
from pathlib import Path
from telemetry_logger import SensorReading, check_anomalies, generate_stream, ingest_telemetry


class TestTelemetryLogger(unittest.TestCase):
    def test_anomaly_detection(self):
        bad = SensorReading("DEV-1", "2026-01-01T00:00:00Z", 55.0, 50.0, 1013.0, 3.0)
        alerts = check_anomalies(bad)
        self.assertEqual(len(alerts), 2)

    def test_ingest_persists_to_sqlite_and_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            stream = generate_stream(num_readings=30, seed=123)
            result = ingest_telemetry(stream, data_dir=data_dir)
            self.assertEqual(result["ingested"], 30)
            self.assertGreaterEqual(result["alerts_count"], 2)
            self.assertTrue((data_dir / "alerts.json").exists())

            conn = sqlite3.connect(data_dir / "telemetry.db")
            try:
                count = conn.execute("SELECT COUNT(*) FROM telemetry").fetchone()[0]
                self.assertEqual(count, 30)
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
