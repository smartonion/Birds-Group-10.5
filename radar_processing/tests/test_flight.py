from datetime import datetime, timezone
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from radar import context, processor, retention

ARCHIVED_SCAN = os.getenv("RADAR_TEST_MANIFEST")


class Flight(unittest.TestCase):
    def test_seasonal_context(self):
        for month, offset in [(1, "-06:00"), (8, "-05:00")]:
            t = datetime(2025, month, 15, 8, tzinfo=timezone.utc)
            m = context.observation_time(t, "KLSX", -90.68, 38.7)
            self.assertTrue(m["local_civil"].endswith(offset))
            self.assertLess(m["solar_elevation_deg"], 0)
            self.assertLess(m["minutes_until_sunrise"], 400)
            self.assertGreater(m["minutes_since_sunset"], 250)

    @unittest.skipUnless(ARCHIVED_SCAN, "requires the archived radar scan")
    def test_schema_rejects_bad_metadata(self):
        m = processor.validate_result(Path(ARCHIVED_SCAN).parent)
        m["grid"]["columns"] = "54"
        with self.assertRaisesRegex(ValueError, "schema"):
            processor.check_schema(m, "result-v1.2.schema.json")

    def test_managed_expiry(self):
        key = "2025/01/15/KLSX/KLSX20250115_080315_V06"
        def acquire(source, root):
            path = root / source
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"test")
            return path, {"sha256": processor.sha256(path)}, source
        with TemporaryDirectory() as tmp, patch.object(retention, "acquire", acquire):
            root = Path(tmp)
            with retention.leased_volume(key, root, 0, processor.result_lock) as (lease, _, _):
                self.assertEqual(lease.read_bytes(), b"test")
                with retention.leased_volume(key, root, None, processor.result_lock) as (second, _, _):
                    self.assertEqual(second.read_bytes(), lease.read_bytes())
            self.assertFalse((root / key).exists())
            (root / key).write_bytes(b"test")
            with retention.leased_volume(key, root, 0, processor.result_lock):
                pass
            self.assertTrue((root / key).is_file())

