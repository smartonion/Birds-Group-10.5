from datetime import datetime, timezone
import hashlib
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from experiments import hrrr


def fixture():
    text = "SNPARM = PRES;TMPC;TMWC;DWPC;THTE;DRCT;SKNT;OMEG;CFRL;HGHT\n"
    for h in (0, 1):
        text += (f"STID = KSTL TIME = 251008/0{h}00\nSLAT = 38.75 SLON = -90.37\n"
                 f"STIM = {h}\nCFRL HGHT\n1000 8 5 2 270 0 10 0\n0 400\n"
                 "950 7 5 1 270 270 10 0\n0 800\n")
    return text.encode()


class Wind(unittest.TestCase):
    def test_layer_center_and_wind_from(self):
        cycle = datetime(2025, 10, 8, tzinfo=timezone.utc)
        profile = hrrr.read_sounding(fixture().decode(), "KSTL")[cycle][0]
        east, north = hrrr.interpolate(profile, 600)
        self.assertAlmostEqual(east, 2.572222222)
        self.assertAlmostEqual(north, -2.572222222)
        self.assertIsNone(hrrr.interpolate(profile, 200))
        self.assertIsNone(hrrr.interpolate([(0, 0, 0), (1001, 1, 1)], 500))

    def test_cache_identity_and_corruption(self):
        cycle = datetime(2025, 10, 8, tzinfo=timezone.utc)
        with TemporaryDirectory() as directory, patch.object(hrrr.urllib.request, "urlopen") as request:
            request.return_value.__enter__.return_value.read.return_value = fixture()
            p = hrrr.acquire_sounding(cycle, "KSTL", directory)
            self.assertEqual(p, hrrr.acquire_sounding(cycle, "KSTL", directory))
            self.assertEqual(request.call_count, 1)
            Path(p).write_bytes(fixture().replace(b"KSTL", b"KSUS"))
            with self.assertRaisesRegex(ValueError, "Wrong station"):
                hrrr.acquire_sounding(cycle, "KSTL", directory)

    def test_air_vector_at_scan_time_and_altitude(self):
        # At 600 m the synthetic wind blows southeast. Subtract its north component algebraically.
        with TemporaryDirectory() as directory:
            path = Path(directory)
            profile = path / "velocity_profile.csv"
            profile.write_text("height,reference_valid,u,v,ff,dd\n500,TRUE,3,4,5,36.869898\n")
            manifest = dict(utc="2025-10-08T00:30:00Z",result_id="fixture",
                configuration={"layer_height_m":200},grid={"latitude":38.7,"longitude":-90.68},
                artifacts={profile.name:{"sha256":hashlib.sha256(profile.read_bytes()).hexdigest()}})
            (path/"result.json").write_text(json.dumps(manifest))
            (path/"sounding.buf").write_bytes(fixture())
            layer = hrrr.pair(path/"result.json", source_file=path/"sounding.buf")["layers"][0]
            self.assertEqual(layer["center_m_asl"], 600)
            self.assertAlmostEqual(layer["air_u_ms"], 3-2.572222222)
            self.assertAlmostEqual(layer["air_v_ms"], 4+2.572222222)
            self.assertGreater(layer["heading_deg"],0)
            self.assertLess(layer["heading_deg"],5)

    def test_archived_api_fallback_and_receipt(self):
        cycle=datetime(2025,10,8,tzinfo=timezone.utc)
        canonical=hrrr.archive_url(cycle,"KSTL")
        with TemporaryDirectory() as directory, patch.object(hrrr.urllib.request,"urlopen") as request:
            request.side_effect=[HTTPError(canonical,429,"Busy",{},None),BytesIO(fixture())]
            path=hrrr.acquire_sounding(cycle,"KSTL",directory)
            receipt=json.loads(path.with_suffix(".source.json").read_text())
            self.assertEqual(receipt["source"],canonical)
            self.assertEqual(receipt["retrieval_url"],request.call_args_list[1].args[0])
            self.assertIn("/nws/bufkit.txt?model=HRRR&station=KSTL",receipt["retrieval_url"])
            self.assertEqual(receipt["sha256"],hashlib.sha256(fixture()).hexdigest())
            self.assertEqual(path,hrrr.acquire_sounding(cycle,"KSTL",directory))
            self.assertEqual(request.call_count,2)
