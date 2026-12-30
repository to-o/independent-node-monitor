"""Offline queue/scheduler tests. No proxy/endpoint network is used."""
import contextlib
import datetime as dt
import importlib
import json
import os
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import jobs

SYNTHETIC = [
    dict(id="node-a", name="Synthetic A", port=22001, factor=1),
    dict(id="node-b", name="Synthetic B", port=22002, factor=2),
    dict(id="node-c", name="Synthetic C", port=22003, factor=10),
]


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        jobs.atomic_json(self.root / "nodes.json", SYNTHETIC)
        self.store = jobs.JobStore(self.root)
        self._template()
        jobs.refresh_runtime_version(self.root)

    def test_create_default_and_select_without_copying_credentials(self):
        job = self.store.create({})
        self.assertEqual(job["status"], "queued")
        cfg = job["config"]
        self.assertEqual((cfg["interval_minutes"], cfg["download_interval_minutes"], cfg["duration_hours"]), (10,30,24))
        self.assertEqual(cfg["node_ids"], ["node-a","node-b","node-c"])
        self.assertEqual(cfg["sites"], ["google","openai"])
        path = self.store.job_path(job["id"])
        self.assertEqual({p.name for p in path.iterdir()}, {"job.json"})
        self.assertEqual(path.stat().st_mode & 0o777, 0o700)
        self.assertEqual((path/"job.json").stat().st_mode & 0o777, 0o600)
        job = self.store.create({"sites":["openai"],"node_ids":["node-c"],"budget_mib":20,
                                 "download_bytes":262144,"download_interval_minutes":0})
        self.assertEqual(job["config"]["download_budget_mib"], 20)
        self.assertEqual(job["config"]["download_bytes"], 262144)
        self.assertEqual(job["config"]["node_ids"], ["node-c"])

    def test_reject_arbitrary_url_bad_identifiers_and_bounds(self):
        for config in ({"url":"https://not-allowed.invalid"},{"sites":["https://test.invalid"]},
                       {"sites":[]},{"node_ids":["missing"]},{"node_ids":["node-a","node-a"]},
                       {"interval_minutes":True},{"download_bytes":1},{"download_bytes":16*jobs.MIB+1},
                       {"duration_hours":169},{"download_interval_minutes":1},
                       {"budget_mib":10,"download_budget_mib":20},{"unknown":1},
                       {"download_budget_mib":float("nan")}):
            with self.subTest(config=config), self.assertRaises(ValueError):
                self.store.create(config)
        self.assertFalse(self.store.list())
        with self.assertRaises(KeyError):
            self.store.job_path("../../nodes.json")

    def test_queue_stop_claim_is_serialized_and_idempotent(self):
        a,b = self.store.create({}), self.store.create({})
        self.assertEqual(self.store.claim(a["id"])["status"], "running")
        self.assertIsNone(self.store.claim(b["id"]))
        self.assertEqual(self.store.stop(a["id"])["status"], "stopping")
        self.assertIsNone(self.store.claim(b["id"]))
        self.assertEqual(self.store.finish(a["id"],"completed")["status"], "stopped")
        self.assertEqual(self.store.stop(a["id"])["status"], "stopped")
        self.assertEqual(self.store.claim(b["id"])["status"], "running")
        c=self.store.create({})
        self.assertEqual(self.store.stop(c["id"])["status"], "stopped")
        self.assertIsNone(self.store.claim(c["id"]))

    def _template(self):
        (self.root/"core").mkdir(mode=0o700);(self.root/"bin").mkdir(mode=0o700)
        for path, mode, content in (
                (self.root/"core"/"config.yaml",0o600,"SYNTHETIC TEMPLATE ONLY"),
                (self.root/"bin"/"mihomo",0o700,"SYNTHETIC BIN ONLY")):
            fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,mode)
            with os.fdopen(fd,"w") as f:f.write(content)

    def test_worker_publishes_version_while_baseline_is_running(self):
        (self.root/".runtime-version.json").unlink()
        with self.assertRaisesRegex(ValueError,"尚未就绪"):
            self.store.create({})
        jobs.atomic_json(self.root/"campaign.json",{"state":"running"})
        worker=jobs.Worker(self.store,poll=0)
        def step():
            version=jobs.read_json(self.root/".runtime-version.json")
            self.assertEqual(set(version),{"version"})
            self.assertEqual(self.store.create({})["template_version"],version["version"])
            worker.request_shutdown()
            return False
        with mock.patch.object(worker,"step",side_effect=step):
            worker.run()

    def test_worker_waits_for_baseline_then_ports_then_creates_snapshot(self):
        job=self.store.create({"node_ids":["node-b"]})
        worker=jobs.Worker(self.store)
        jobs.atomic_json(self.root/"campaign.json",{"state":"running"})
        with mock.patch.object(jobs,"ports_available") as ports, mock.patch.object(worker,"_child") as child:
            self.assertFalse(worker.step())
            ports.assert_not_called();child.assert_not_called()
        jobs.atomic_json(self.root/"campaign.json",{"state":"complete"})
        with mock.patch.object(jobs,"ports_available",return_value=False), mock.patch.object(worker,"_child") as child:
            self.assertFalse(worker.step())
            child.assert_not_called()
        def synthetic_child(record):
            p=self.store.job_path(record["id"])
            self.assertEqual(jobs.read_json(p/"nodes.json"),[SYNTHETIC[1]])
            self.assertEqual((p/"core"/"config.yaml").read_text(),"SYNTHETIC TEMPLATE ONLY")
            jobs.atomic_json(p/"campaign.json",{"state":"complete"})
            return 0
        with mock.patch.object(jobs,"ports_available",return_value=True) as ports, mock.patch.object(worker,"_child",side_effect=synthetic_child):
            self.assertTrue(worker.step())
            ports.assert_called_once_with(SYNTHETIC)
        self.assertEqual(self.store.get(job["id"])["status"],"completed")

    def test_worker_refuses_changed_inventory_and_stop_during_preparation(self):
        job=self.store.create({})
        rows=SYNTHETIC[:-1]
        jobs.atomic_json(self.root/"nodes.json",rows)
        with mock.patch.object(jobs,"ports_available",return_value=True), mock.patch.object(jobs.Worker,"_child") as child:
            self.assertTrue(jobs.Worker(self.store).step())
            child.assert_not_called()
        self.assertEqual(self.store.get(job["id"])["status"], "failed")
        job=self.store.create({})
        self.store.stop(job["id"])
        with mock.patch.object(jobs.Worker,"_child") as child:
            self.assertFalse(jobs.Worker(self.store).step());child.assert_not_called()

    def test_same_named_runtime_replacement_invalidates_queued_job(self):
        job = self.store.create({})
        path = self.root / "core" / "config.yaml"
        path.write_text("CHANGED SYNTHETIC TEMPLATE")
        with self.assertRaisesRegex(ValueError, "runtime changed"):
            jobs.prepare_job(self.store, job)
        current = self.store.create({})
        self.assertNotEqual(job["template_version"], current["template_version"])
        self.assertEqual(jobs.prepare_job(self.store, current), SYNTHETIC)
        snapshot = self.store.job_path(current["id"]) / "core" / "config.yaml"
        snapshot.write_text("ALTERED SYNTHETIC SNAPSHOT")
        with self.assertRaisesRegex(ValueError, "snapshot changed"):
            jobs.prepare_job(self.store, current)

    def test_stop_snapshot_reconciles_running_rows(self):
        job=self.store.create({})
        path=self.store.job_path(job["id"])
        jobs.atomic_json(path/"campaign.json",{"state":"running"})
        with contextlib.closing(sqlite3.connect(path/"monitor.sqlite3")) as db:
            db.executescript("CREATE TABLE slots(status,note);CREATE TABLE download_slots(status,note);CREATE TABLE rounds(status,note,end);"
                             "INSERT INTO slots VALUES('running',NULL);INSERT INTO download_slots VALUES('complete',NULL);INSERT INTO rounds VALUES('running',NULL,NULL);")
            db.commit()
            jobs.stop_snapshot(path)
            self.assertEqual(db.execute("SELECT status FROM slots").fetchone()[0],"interrupted")
            self.assertEqual(db.execute("SELECT status FROM download_slots").fetchone()[0],"complete")
            self.assertEqual(db.execute("SELECT status FROM rounds").fetchone()[0],"interrupted")
        self.assertEqual(jobs.read_json(path/"campaign.json")["state"],"stopped")

    def test_service_shutdown_keeps_running_job_and_reuses_snapshot(self):
        job=self.store.create({})
        worker=jobs.Worker(self.store)
        with mock.patch.object(jobs,"ports_available",return_value=True):
            def child(record):
                worker.request_shutdown()
                return 0
            with mock.patch.object(worker,"_child",side_effect=child):
                self.assertFalse(worker.step())
            self.assertEqual(self.store.get(job["id"])["status"],"running")
            marker=self.store.job_path(job["id"])/".prepared.json"
            before=marker.read_bytes()
            worker=jobs.Worker(self.store)
            def resume(record):
                jobs.atomic_json(self.store.job_path(record["id"])/"campaign.json",{"state":"complete"})
                return 0
            with mock.patch.object(worker,"_child",side_effect=resume):
                self.assertTrue(worker.step())
            self.assertEqual(marker.read_bytes(),before)
            self.assertEqual(self.store.get(job["id"])["status"],"completed")


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);jobs.atomic_json(self.root/"nodes.json",SYNTHETIC)
        with mock.patch.dict(os.environ,{"NODE_MONITOR_STATE":str(self.root)}):
            self.m=importlib.import_module("monitor")
            self.sup=importlib.import_module("supervisor")
        cfg=jobs.normalize({},SYNTHETIC)
        patch=mock.patch.multiple(self.m, ROOT=self.root, DB=self.root/"monitor.sqlite3",
                                  CAMPAIGN=self.root/"campaign.json", NODES=SYNTHETIC, JOB_CONFIG=cfg,
                                  SPEED_BYTES=jobs.MIB, DAILY_BUDGET=160*jobs.MIB, SITES=("google","openai"))
        patch.start();self.addCleanup(patch.stop)

    def test_independent_cadence_and_no_backfill(self):
        with mock.patch.object(self.m.time,"time",return_value=1800000000):
            meta=self.sup.make_campaign()
        self.assertEqual((meta["interval_seconds"],meta["download_interval_seconds"]),(600,1800))
        self.assertEqual((meta["planned_slots"],meta["planned_download_slots"]),(144,48))
        anchor=meta["anchor_utc_epoch"]
        with contextlib.closing(self.m.db()) as c:
            self.assertEqual(self.sup.next_slot(c,meta,"slots",600,144,anchor+1900),3)
            self.assertEqual(self.sup.next_slot(c,meta,"download_slots",1800,48,anchor+1900),1)
            self.assertEqual(c.execute("SELECT count(*) FROM slots WHERE status='missed' AND actual_utc IS NULL").fetchone()[0],3)
            self.assertEqual(c.execute("SELECT count(*) FROM download_slots WHERE status='missed'").fetchone()[0],1)
            self.sup.record_slot(c,meta,"slots",600,3,"running",network={"device":"wlo1"})
            self.sup.record_slot(c,meta,"slots",600,3,"complete",rid=1)
            self.assertIsNone(self.sup.next_slot(c,meta,"slots",600,144,anchor+1900))
            self.assertIsNotNone(c.execute("SELECT actual_utc FROM slots WHERE slot=3").fetchone()[0])

    def test_download_gets_a_window_without_overlapping_sites(self):
        meta=self.sup.make_campaign()
        anchor=meta["anchor_utc_epoch"]
        due=[("slots",600,0,"sites"),("download_slots",1800,0,"download")]
        chosen,end=self.sup.choose_due(meta,due,anchor)
        self.assertEqual(chosen,due[1])
        self.assertEqual(end,anchor+300)
        chosen,end=self.sup.choose_due(meta,due[:1],anchor+240)
        self.assertEqual(chosen,due[0])
        self.assertEqual(end,anchor+600)
        chosen,end=self.sup.choose_due(meta,[("slots",600,2,"sites")],anchor+1200)
        self.assertEqual(end,anchor+1800)
        with contextlib.closing(self.m.db()) as c:
            self.sup.next_slot(c,meta,"download_slots",1800,48,anchor+1800,
                               blocked_by="sites slot 2")
            self.assertEqual(c.execute("SELECT status,note FROM download_slots WHERE slot=0").fetchone(),
                             ("missed","blocked by sites slot 2"))

    def test_committed_round_survives_later_exception(self):
        meta=self.sup.make_campaign()
        with contextlib.closing(self.m.db()) as c, mock.patch.object(self.m,"wifi_ready",return_value={"device":"wlo1"}):
            def run(*args,**kwargs):
                c.execute("INSERT INTO rounds(id,start,status,slot,kind,note) VALUES(1,?,'complete',0,'sites','2/6')",(self.m.utc(),))
                c.commit()
                raise OSError("simulated cleanup failure")
            with mock.patch.object(self.m,"run",side_effect=run):
                self.sup.execute_slot(c,meta,"slots",600,0,"sites")
            self.assertEqual(c.execute("SELECT status,round_id FROM slots").fetchone(),("complete",1))

    def test_wifi_absence_does_not_call_probe(self):
        meta=self.sup.make_campaign()
        with contextlib.closing(self.m.db()) as c, mock.patch.object(self.m,"wifi_ready",return_value=None), mock.patch.object(self.m,"run") as run:
            self.sup.execute_slot(c,meta,"download_slots",1800,0,"download")
            run.assert_not_called()
            self.assertEqual(c.execute("SELECT status FROM download_slots").fetchone()[0],"wifi_unavailable")

    def test_rotation_reservations_persist_even_after_interruption(self):
        with contextlib.closing(self.m.db()) as c, mock.patch.object(self.m,"DAILY_BUDGET",4*jobs.MIB):
            self.assertEqual([n["id"] for n in self.m.download_candidates(c)],["node-a","node-b"])
            rid=c.execute("INSERT INTO rounds(start,status,kind) VALUES(?,'interrupted','download')",(self.m.utc(),)).lastrowid
            for n in SYNTHETIC[:2]:
                self.m.save(c,rid,[(n["id"],"download",self.m.utc(),"reserved",0,0,None,0,None,int(jobs.MIB*n["factor"]),None,None,None,self.m.raw_utc())])
            self.assertEqual(self.m.budget_spent(c),3*jobs.MIB)
            self.assertEqual([n["id"] for n in self.m.download_candidates(c)],["node-a"])
        with contextlib.closing(self.m.db()) as c, mock.patch.object(self.m,"DAILY_BUDGET",3*jobs.MIB):
            self.assertEqual(self.m.download_candidates(c),[])

    def test_download_initial_coverage_then_cross_window_shortlist(self):
        import quality
        now=dt.datetime(2027,1,1,tzinfo=dt.timezone.utc)
        recent=(now-dt.timedelta(minutes=30)).isoformat()
        old=(now-dt.timedelta(hours=2)).isoformat()
        ranks=[{"id":n["id"],"rounds":5,"score":100-i} for i,n in enumerate(SYNTHETIC)]
        with contextlib.closing(self.m.db()) as c, \
             mock.patch.object(self.m,"now_utc",return_value=now), \
             mock.patch.object(quality,"rank",return_value=ranks):
            rid=c.execute("INSERT INTO rounds(start,status,kind) VALUES(?,'complete','download')",(old,)).lastrowid
            def reserve(n,stamp):
                self.m.save(c,rid,[(n["id"],"download",stamp,"reserved",0,0,None,0,None,
                                    int(jobs.MIB*n["factor"]),None,None,None,stamp)])
            reserve(SYNTHETIC[0],recent)
            reserve(SYNTHETIC[1],recent)
            selected,reason=self.m.download_selection(c)
            self.assertEqual([n["id"] for n in selected],["node-c"])
            reserve(SYNTHETIC[2],old)
            selected,reason=self.m.download_selection(c)
            self.assertEqual(reason,"candidate_retest")
            self.assertEqual([n["id"] for n in selected],["node-c"])
            reserve(SYNTHETIC[2],recent)
            self.assertEqual(self.m.download_selection(c),([],"candidate_retest"))

    def test_budget_exhaustion_still_schedules_endpoint_metrics(self):
        # Inject the endpoint module to isolate the scheduler contract.
        from types import SimpleNamespace
        endpoints=mock.Mock()
        with mock.patch.dict("sys.modules",{"network_metrics":SimpleNamespace(collect_endpoints=endpoints)}), \
             mock.patch.object(self.m,"DAILY_BUDGET",0), mock.patch.object(self.m,"wifi_ready",return_value={"device":"wlo1"}), \
             mock.patch.object(self.m,"campaign_expired",return_value=False), mock.patch.object(self.m.subprocess,"Popen") as spawn:
            rid=self.m.run(0,"download")
            endpoints.assert_called_once_with(self.root/"core/config.yaml",SYNTHETIC,self.m.WIFI_INTERFACE,self.m.DB,rid)
            spawn.assert_not_called()
        with contextlib.closing(self.m.db()) as c:
            self.assertEqual(c.execute("SELECT status FROM rounds WHERE id=?",(rid,)).fetchone()[0],"budget_exhausted")

    def test_single_site_ranking_and_coverage(self):
        now=dt.datetime.now(dt.timezone.utc)
        stamp=now.isoformat(timespec="seconds")
        with contextlib.closing(self.m.db()) as c, mock.patch.object(self.m,"SITES",("google",)):
            self.m.atomic_json(self.m.CAMPAIGN,dict(anchor_utc_epoch=now.timestamp()-3600,anchor_boottime=self.m.boottime()-3600,boot_id=self.m.BOOT_ID,planned_slots=144))
            for slot,status in ((0,"complete"),(1,"missed")):
                c.execute("INSERT INTO slots(slot,status) VALUES(?,?)",(slot,status))
            rid=c.execute("INSERT INTO rounds(start,status,kind,slot) VALUES(?,'complete','sites',0)",(stamp,)).lastrowid
            self.m.save(c,rid,[("node-a","google",stamp,"ok",204,100,90,0,None,0,50,10,None,stamp)])
            rank=self.m.ranking(c)[0]
            self.assertEqual((rank["rounds"],rank["both_pct"],rank["google_pct"],rank["openai_pct"],rank["coverage_pct"]), (1,100,100,None,50))
            self.assertTrue(rank["provisional"])

    def test_recover_completed_round_only_not_running(self):
        with contextlib.closing(self.m.db()) as c:
            for slot,status in ((0,"complete"),(1,"running")):
                c.execute("INSERT INTO slots(slot,status) VALUES(?,'running')",(slot,))
                c.execute("INSERT INTO rounds(start,status,kind,slot) VALUES(?,?,'sites',?)",(self.m.utc(),status,slot))
            self.sup.recover_interrupted(c)
            self.assertEqual(c.execute("SELECT status FROM slots ORDER BY slot").fetchall(),[("complete",),("interrupted",)])


if __name__=="__main__":
    unittest.main()
