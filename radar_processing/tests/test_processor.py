import bz2
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch

from radar import download as dl
from radar import processor as p


def frame(payload, final=False):
    data = bz2.compress(payload)
    return struct.pack(">i",len(data)*(-1 if final else 1))+data


class Contract(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root/"alias"
        self.bytes = b"AR2V0006.001"+struct.pack(">II4s",20000,12345,b"KLSX")+frame(b"first")+frame(b"second",True)
        self.source.write_bytes(self.bytes)

    def test_identity_and_truncation(self):
        obj = dl.inspect_volume(self.source)
        self.assertEqual(obj["station"],"KLSX")
        for data in (b"HTML",self.bytes[:-1],self.bytes+bytes(1),self.bytes[:24]+frame(b"first")):
            self.source.write_bytes(data)
            with self.assertRaises(ValueError):
                dl.inspect_volume(self.source)

    def test_header_mismatch(self):
        for name in ("KLSX20251008_012615_V06","KABC20241003_000012_V06"):
            with self.assertRaisesRegex(ValueError,"identity"):
                dl.inspect_volume(self.source,name)

    def test_wrong_station_failure(self):
        with self.assertRaisesRegex(ValueError,"station"):
            p.process_scan(self.source,self.root/"out",expected_station="KABC")
        err, = (self.root/"out"/"failures").glob("*.json")
        self.assertEqual(p.read_json(err)["status"],"technical_failure")

    def test_configuration_and_assets(self):
        for cfg in ({"min_overlap":2},{"grid_m":6000},{"max_range_km":True},{"min_range_km":90}):
            with self.assertRaises(ValueError):
                p.configuration(cfg)
        self.assertIsNone(p.mask_asset("KABC","auto")[0])
        with self.assertRaisesRegex(ValueError,"station"):
            p.mask_asset("KABC",p.HERE/"assets/KLSX.json")

    def test_time_and_nearest(self):
        with self.assertRaises(ValueError):
            dl.utc("2025-10-01")
        with patch.object(dl,"discover",return_value=[]):
            with self.assertRaises(LookupError):
                dl.closest("KLSX","2025-10-01T00:00:00Z")
        self.assertEqual(p.night_date(dl.utc("2025-10-08T01:25:00Z"),-90.68,38.70),
                         ("2025-10-07","night"))
        self.assertEqual(p.night_date(dl.utc("2025-10-08T18:25:00Z"),-90.68,38.70)[1],"day")

    def test_no_valid_result_from_marker(self):
        (self.root/"done").touch()
        with self.assertRaises(FileNotFoundError):
            p.validate_result(self.root)

    def test_model_or_runtime_failure(self):
        with patch.dict("os.environ",{"RADAR_RSCRIPT":str(self.root/"nonexistent")}):
            with self.assertRaisesRegex(RuntimeError,"Rscript"):
                p.environment()
        def fake_env(mode,args,*rest):
            p.write_json(args[0],{k:str(self.source) for k in ("model","torch","mistnet")})
        with patch.object(p,"invoke",fake_env):
            with self.assertRaisesRegex(ValueError,"model checksum"):
                p.environment()

    def test_id_order(self):
        self.assertEqual(p.digest({"one":1,"two":2}),p.digest({"two":2,"one":1}))
        self.assertNotEqual(p.digest(p.configuration()),p.digest(p.configuration({"min_overlap":.7})))

    def test_cache_and_partial_download(self):
        key="2024/10/03/KLSX/"+dl.inspect_volume(self.source)["scan_id"]
        import io
        def deliver(url,consume):
            stream=io.BytesIO(self.bytes)
            stream.headers={"Content-Length":str(len(self.bytes)+1)}
            consume(stream)
        with patch.object(dl,"fetch",deliver), self.assertRaises(EOFError):
            dl.acquire(key,self.root/"cache")
        self.assertFalse((self.root/"cache"/key).exists())

if __name__=="__main__":
    unittest.main()

