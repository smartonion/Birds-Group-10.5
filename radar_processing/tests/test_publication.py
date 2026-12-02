from concurrent.futures import ThreadPoolExecutor
import csv
import json
from pathlib import Path
import struct
import tempfile
import time
import unittest
from unittest.mock import patch

from radar import processor as p
from test_processor import frame


class Publication(unittest.TestCase):
    def test_competing_jobs_and_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            raw=root/"raw"
            raw.write_bytes(b"AR2V0006.001"+struct.pack(">II4s",20000,12345,b"KLSX")+frame(b"one")+frame(b"two",True))
            executions=[]
            def simulate(mode,args,stage,temp,log):
                job=p.read_json(args[0])
                executions.append(str(stage))
                time.sleep(.05)
                regional=dict.fromkeys(("vir","rtr","ff","dd","u","v","height"))
                grid=dict(longitude=-90.68,latitude=38.70,spacing_m=3000,rows=54,columns=54,
                          crs="WGS 84 / Azimuthal Equidistant",extent_m=[-81000,81000,-81000,81000],
                          antenna_m_asl=200)
                coverage=dict(total=2916,eligible=2228,retained=0,before_clutter=0,retained_km2=0,
                              quadrant_fractions=dict.fromkeys(("NW","NE","SW","SE"),0),
                              range_fractions=dict(within_35km=0,beyond_35km=0))
                science=dict(regional=regional,grid=grid,coverage=coverage,timing_s={},warnings=[],
                             sweep_indices=[1,2,3,4,5],classified_elevations_deg=[.5,1,1.5,2,3],
                             segmented_bytes=1024,effective_vol2bird_options="fixture")
                p.write_json(stage/"science.json",science)
                p.write_json(stage/"regional.json",regional)
                (stage/"profile.csv").write_text("eta,ff,dd,height,w\n"+"1,2,3,4,5\n"*20)
                for name in ["diagnostics.tif","vir_3km.tif"]+(["vir_6km.tif"] if job["config"]["aggregate_6km"] else []):
                    (stage/name).write_bytes(b"mock transport fixture")
                Path(log).write_text("")
            runtime=dict(R="4.4.1",packages={},platform="fixture",geospatial={},sha256={})
            with patch.object(p,"environment",return_value=(runtime,"model")),patch.object(p,"invoke",simulate):
                def job(config=None):
                    return p.process_scan(raw,root/"results",config=config)
                with ThreadPoolExecutor(2) as pool:
                    runs=list(pool.map(lambda _:job(),range(2)))
                self.assertEqual(len(executions),1)
                self.assertEqual(sorted(r["cached"] for r in runs),[False,True])
                self.assertEqual(runs[0]["status"],"insufficient")
                self.assertEqual(runs[0]["result_id"],runs[1]["result_id"])
                with ThreadPoolExecutor(2) as pool:
                    x,y=pool.map(job,[{"min_overlap":.6},{"min_overlap":.7}])
                self.assertNotEqual(x["result_id"],y["result_id"])
                self.assertEqual(len(set(executions)),3)
                published=Path(runs[0]["manifest"]).parent
                (published/"profile.csv").write_text("incomplete")
                self.assertFalse(job()["cached"])
                self.assertEqual(len(list(published.parent.glob("*.incomplete-*"))),1)
                self.assertEqual(len(executions),4)
                with self.assertRaisesRegex(ValueError,"five minutes"):
                    p.process_scan(raw,root/"results",target="2025-01-01T00:00:00Z")

