import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from radar.history import period_label, summarize, traffic
from radar.download import utc


class HistoricalSummaries(unittest.TestCase):
    def test_all_scheduled_observations_missing(self):
        with TemporaryDirectory() as tmp:
            inventory=Path(tmp)/"inventory.json"
            inventory.write_text(json.dumps({"scans":[],"schedule":{"night":{"2025-04-15":1}}}))
            group=summarize(inventory)["groups"][0]
            self.assertEqual((group["observations"],group["expected_observations"]),(0,1))
            self.assertIsNone(group["observed_transport_cm2_per_km"])

    def test_time_bounds_and_units(self):
        times=[utc("2025-01-01T"+t+"Z") for t in ("00:00:00","00:30:00","01:00:00","02:00:00")]
        self.assertEqual(traffic(list(zip(times,[10,30,None,100])),45),(10,0.5))
        self.assertEqual(traffic([(times[0],10)],45),(None,0))
        self.assertEqual(period_label("2025-12-31","seasonal"),"2026-DJF")

    def test_equal_date_weight_wrap_and_missing_schedule(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            inventory=[]
            meta={}
            for i,(date,t,vir,dd) in enumerate([("2025-01-01","04:00",1,359),("2025-01-01","04:30",3,1),("2025-01-02","03:45",10,0)]):
                directory=root/str(i);directory.mkdir()
                path=directory/"result.json"
                m=dict(station="KLSX",grid_id="KLSX-test",processor_version="1.2.0",configuration={},clutter_mask={},
                       result_id=str(i),scan_id=str(i),utc=f"{date}T{t}:00Z",migration_night=date,solar_period="night",
                       regional=dict(vir=vir,rtr=vir,ff=2,u=0,v=2,height=400,dd=dd))
                path.write_text(json.dumps(m))
                (directory/"profile.csv").write_text("height,eta,gap,n,u,v,ff\n200,10,FALSE,40,0,2,2\n")
                inventory.append({"manifest":f"{i}/result.json"})
                meta[directory]=m
            spec=root/"inventory.json"
            data={"scans":inventory,"schedule":{"night":{"2025-01-01":2,"2025-01-02":1,"2025-02-01":1}}}
            spec.write_text(json.dumps(data))
            with patch("radar.history.validate_result",side_effect=meta.__getitem__):
                jan,feb=summarize(spec)["groups"]
                self.assertEqual(jan["metrics"]["regional.vir"],dict(value=6.,dates=2,observations=3))
                angle=jan["circular"]["track"]["direction_deg"]
                self.assertLess(min(angle,360-angle),1e-8)
                self.assertEqual(jan["observed_transport_cm2_per_km"],1.)
                self.assertEqual(feb["observations"],0)
                self.assertIsNone(feb["observed_transport_cm2_per_km"])
                inventory.append(inventory[0])
                spec.write_text(json.dumps(data))
                with self.assertRaisesRegex(ValueError,"Duplicate scan"):
                    summarize(spec)

