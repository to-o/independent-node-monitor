"""Purely synthetic database and mocked ICMP probes; never use real networking."""
import contextlib
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest import mock

import quality as q

NODES = [
    {"id": "a", "name": "Synthetic A", "factor": 1},
    {"id": "b", "name": "Synthetic B", "factor": 2},
    {"id": "c", "name": "Synthetic unmeasured", "factor": 10},
]


class QualityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name, "metrics.sqlite3")
        self.conn = sqlite3.connect(self.db)
        self.addCleanup(self.conn.close)
        self.conn.executescript("""
            CREATE TABLE rounds(id INTEGER PRIMARY KEY,status TEXT,slot INTEGER,kind TEXT,start TEXT,end TEXT,network TEXT);
            CREATE TABLE samples(round_id INTEGER,node TEXT,site TEXT,stamp TEXT,status TEXT,http INTEGER,
              ms REAL,connect_ms REAL,ttfb REAL,body_ms REAL,bytes INTEGER,mbps REAL,weighted INTEGER,
              error_kind TEXT,raw_utc TEXT,PRIMARY KEY(round_id,node,site));
            CREATE TABLE slots(slot INTEGER PRIMARY KEY,status TEXT,round_id INTEGER,planned_utc TEXT,actual_utc TEXT,network TEXT);
            CREATE TABLE download_slots(slot INTEGER PRIMARY KEY,status TEXT,round_id INTEGER,planned_utc TEXT,actual_utc TEXT);
            CREATE TABLE endpoint_probes(round_id INTEGER,node TEXT,stamp TEXT,status TEXT,tx INTEGER,rx INTEGER,
              loss_pct REAL,rtt_avg_ms REAL,rtt_jitter_ms REAL,PRIMARY KEY(round_id,node));
        """)

    def round(self, rid, slot, status="complete", kind="sites", stamp="2026-01-01T00:00:00+00:00", slot_status=None):
        self.conn.execute("INSERT INTO rounds VALUES(?,?,?,?,?,?,?)",(rid,status,slot,kind,stamp,stamp,"PRIVATE_UNNEEDED_FIELD"))
        table = "download_slots" if kind == "download" else "slots"
        self.conn.execute(f"INSERT OR REPLACE INTO {table}(slot,status,round_id,planned_utc,actual_utc) VALUES(?,?,?,?,?)",
                          (slot, slot_status or status, rid, stamp, stamp))

    def sample(self, rid, node, site, status="ok", total=100, speed=None,
               stamp="2026-01-01T00:00:00+00:00", bytes_=0, weighted=0):
        self.conn.execute("INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                          (rid,node,site,stamp,status,204 if site=="google" else 401,
                           total,total*.2,total*.6,total*.4,bytes_,speed,weighted,None,stamp))

    def pair(self, rid, node, status_g="ok", status_o="ok", **kwargs):
        self.sample(rid,node,"google",status_g,**kwargs)
        self.sample(rid,node,"openai",status_o,**kwargs)

    def rank(self, planned_slots=None, sites=None):
        self.conn.commit()
        return {r["id"]:r for r in q.rank(self.db,NODES,planned_slots,sites)}

    def test_complete_site_rounds_only_and_unmeasured_is_not_zero(self):
        self.round(1,0)
        self.pair(1,"a")
        self.sample(1,"b","google")
        self.round(2,1,status="invalid")
        self.pair(2,"a","timeout","timeout")
        self.round(3,0,kind="download")
        self.sample(3,"a","download",speed=20,bytes_=1048576,weighted=1048576)
        self.round(4,2,status="running")
        self.pair(4,"a","timeout","timeout")
        ranked=self.rank(144)
        a,b,c=ranked["a"],ranked["b"],ranked["c"]
        self.assertEqual(a["expected_rounds"],1)
        self.assertEqual((a["rounds"],a["both_pct"],a["failure_pct"]),(1,100,0))
        self.assertEqual((a["coverage_pct"],a["planned_coverage_pct"]),(100,.69))
        self.assertEqual((a["download_samples"],a["download_mbps_median"]),(1,20))
        self.assertTrue(a["provisional"])
        self.assertIsNone(b["both_pct"])
        self.assertEqual(b["google_pct"],100)
        self.assertIsNone(c["score"])
        self.assertIsNone(c["google_pct"])
        self.assertEqual(c["status"],"no_data")
        self.assertEqual(q.rank(self.db,NODES,144)[-1]["id"],"c")
        parts=a["score_components"]
        self.assertEqual(sum(p["weight"] for p in parts),100)
        self.assertAlmostEqual(sum(p["contribution"] or 0 for p in parts),a["raw_score"],delta=.05)
        missing=next(p for p in parts if p["key"]=="throughput_stability")
        self.assertIsNone(missing["value"])
        self.assertFalse(missing["available"])
        self.assertAlmostEqual(a["score"],a["raw_score"]*(.70+.003*a["confidence_pct"]),delta=.03)

    def test_single_site_does_not_fabricate_second_site(self):
        self.round(1,0)
        self.sample(1,"a","google")
        self.sample(1,"a","openai","timeout")
        self.round(2,1)
        self.sample(2,"a","google","timeout")
        a=self.rank(2,["google"])["a"]
        self.assertEqual((a["rounds"],a["google_pct"],a["selected_success_pct"]),(2,50,50))
        self.assertIsNone(a["openai_pct"])
        self.assertIsNone(a["both_pct"])
        self.assertIsNone(a["both_ok"])
        self.assertEqual(a["failure_pct"],50)
        self.assertEqual(a["max_failure_streak"],1)
        self.assertEqual(next(c["weight"] for c in a["score_components"] if c["key"]=="google_reliability"),55)

    def test_failure_streak_breaks_on_unobserved_gap(self):
        self.round(1,0);self.pair(1,"a","timeout")
        self.round(2,1,"invalid");self.pair(2,"a","timeout")
        self.round(3,2);self.pair(3,"a","timeout")
        self.round(4,3);self.pair(4,"a","timeout")
        self.round(5,4);self.pair(5,"a")
        self.round(6,5);self.sample(6,"a","google")  # partial measurement
        a=self.rank(6)["a"]
        self.assertEqual((a["rounds"],a["both_ok"]),(4,1))
        self.assertEqual(a["max_failure_streak"],2)
        self.assertIsNone(a["latest_failure_streak"])
        self.assertEqual(a["coverage_pct"],80)

    def test_latencies_success_only_and_download_variability(self):
        for rid,total in enumerate((50,100,200),1):
            stamp=f"2026-01-01T{rid+10:02d}:00:00+00:00"
            self.round(rid,rid-1,stamp=stamp)
            self.pair(rid,"a",total=total,stamp=stamp)
        self.round(4,3); self.pair(4,"a","timeout","timeout",total=99999)
        for rid,speed in enumerate((10,20,30),5):
            self.round(rid,rid-5,kind="download")
            self.sample(rid,"a","download",speed=speed,bytes_=1048576,weighted=2097152)
        a=self.rank(4)["a"]
        self.assertEqual((a["google_p50_ms"],a["google_p95_ms"],a["google_p99_ms"]),(100,200,200))
        self.assertEqual(a["google_jitter_ms"],100)
        self.assertEqual((a["google_connect_p50_ms"],a["google_ttfb_p50_ms"]),(20,60))
        self.assertEqual(a["download_mbps_median"],20)
        self.assertEqual(a["download_volatility_pct"],50)
        detail=q.detail(self.db,"a",4)
        self.assertEqual(detail["factor"],2)
        self.assertEqual(len(detail["samples"]),11)
        self.assertEqual(len(detail["slots"]),7)
        self.assertNotIn("PRIVATE_UNNEEDED_FIELD",json.dumps(detail))

    def test_confidence_increases_with_valid_coverage_and_span(self):
        for rid in range(1,25):
            stamp=f"2026-01-01T{rid-1:02d}:00:00+00:00"
            self.round(rid,rid-1,stamp=stamp)
            self.pair(rid,"a",stamp=stamp)
            if rid<=3:
                self.pair(rid,"b",stamp=stamp)
        a,b=(self.rank(24)[k] for k in ("a","b"))
        self.assertFalse(a["provisional"])
        self.assertTrue(b["provisional"])
        self.assertGreater(a["confidence_pct"],b["confidence_pct"])
        self.assertGreater(a["score"],b["score"])
        self.assertEqual(a["planned_coverage_pct"],100)

    def test_duplicate_slot_and_explicit_invalid_slot(self):
        self.round(1,0);self.pair(1,"a","timeout")
        self.round(2,0);self.pair(2,"a") # latest completed attempt for the same slot
        self.round(3,1,slot_status="invalid");self.pair(3,"a","timeout")
        a=self.rank(2)["a"]
        self.assertEqual((a["rounds"],a["both_pct"]),(1,100))

    def test_download_only_is_not_website_quality(self):
        for rid,speed in enumerate((10,20,30),1):
            self.round(rid,rid-1,kind="download")
            self.sample(rid,"a","download",speed=speed,bytes_=1048576,weighted=1048576)
        a=self.rank(3,[])["a"]
        self.assertIsNone(a["both_pct"])
        self.assertIsNone(a["google_pct"])
        self.assertEqual(a["download_success_pct"],100)
        self.assertEqual(a["expected_rounds"],3)
        self.assertEqual(a["coverage_pct"],100)
        self.assertIsNotNone(a["score"])
        self.assertEqual(sum(p["weight"] for p in a["score_components"]),100)

    def test_icmp_no_reply_and_unsupported_do_not_change_proxy_score(self):
        for rid in range(1,5):
            self.round(rid,rid-1)
            self.pair(rid,"a")
        before=self.rank(4)["a"]["score"]
        entries=[
            (1,"a","2026-01-01T00:00:00+00:00","ok",3,2,33.3,12,2),
            (2,"a","2026-01-01T00:10:00+00:00","ok",3,3,0,20,4),
            (3,"a","2026-01-01T00:20:00+00:00","no_reply",3,0,100,None,None),
            (4,"a","2026-01-01T00:30:00+00:00","unsupported",None,None,None,None,None),
        ]
        self.conn.executemany("INSERT INTO endpoint_probes VALUES(?,?,?,?,?,?,?,?,?)",entries)
        a=self.rank(4)["a"]
        self.assertEqual(a["icmp_samples"],2)
        self.assertEqual(a["icmp_loss_pct"],16.67)
        self.assertEqual(a["icmp_rtt_avg_ms"],16.8)
        self.assertEqual(a["icmp_jitter_ms"],3)
        self.assertEqual(a["icmp_no_reply_samples"],1)
        self.assertEqual(a["https_failure_pct"],0)
        self.assertEqual(a["score"],before)
        self.assertEqual(len(q.detail(self.db,"a")["endpoint_probes"]),4)

    def test_budget_exhausted_icmp_is_auxiliary_and_no_download_attempt(self):
        self.round(1,0);self.pair(1,"a")
        self.round(2,0,"budget_exhausted","download")
        self.conn.execute("INSERT INTO endpoint_probes VALUES(?,?,?,?,?,?,?,?,?)",
                          (2,"a","2026-01-01T00:00:00+00:00","ok",3,2,33.33,10,1))
        a=self.rank(1)["a"]
        self.assertEqual(a["icmp_samples"],1)
        self.assertEqual(a["icmp_loss_pct"],33.33)
        self.assertEqual(a["download_attempts"],0)
        self.assertEqual(a["expected_rounds"],1)
        self.assertEqual(a["selected_success_pct"],100)

    def test_detail_metadata_matches_rank_score(self):
        self.round(1,0);self.pair(1,"a")
        a=self.rank(1)["a"]
        same=q.detail(self.db,"a",1,node_meta=NODES[0])
        self.assertEqual(same["name"],a["name"])
        self.assertEqual(same["factor"],a["factor"])
        self.assertEqual(same["score"],a["score"])
        self.assertEqual(same["confidence_pct"],a["confidence_pct"])
        with self.assertRaises(ValueError):
            q.detail(self.db,"a",node_meta=NODES[1])

    def test_rotated_download_slots_not_all_expected_for_every_node(self):
        self.round(1,0,kind="download")
        self.sample(1,"a","download",speed=10,bytes_=1048576,weighted=1048576)
        self.round(2,1,kind="download")
        self.sample(2,"b","download",speed=20,bytes_=1048576,weighted=2097152)
        a=self.rank(2,[])["a"]
        self.assertEqual(a["expected_rounds"],1)
        self.assertEqual(a["coverage_pct"],100)
        self.assertIsNone(a["planned_coverage_pct"])

    def test_no_reply_only_leaves_icmp_loss_unknown(self):
        self.round(1,0);self.pair(1,"a")
        self.conn.execute("INSERT INTO endpoint_probes VALUES(?,?,?,?,?,?,?,?,?)",
                          (1,"a","2026-01-01T00:00:00+00:00","no_reply",3,0,100,None,None))
        a=self.rank(1)["a"]
        self.assertEqual(a["icmp_no_reply_samples"],1)
        self.assertIsNone(a["icmp_loss_pct"])
        self.assertEqual(a["icmp_samples"],0)

    def test_old_database_without_optional_columns(self):
        path=Path(self.temp.name,"legacy.sqlite3")
        with contextlib.closing(sqlite3.connect(path)) as conn:
            conn.executescript("""
              CREATE TABLE rounds(id INTEGER PRIMARY KEY,status TEXT);
              CREATE TABLE samples(round_id INTEGER,node TEXT,site TEXT,status TEXT,ms REAL);
              INSERT INTO rounds VALUES(1,'complete');
              INSERT INTO samples VALUES(1,'a','google','ok',95);
              INSERT INTO samples VALUES(1,'a','openai','ok',112);
            """)
            conn.commit()
        a=q.rank(path,NODES)[0]
        self.assertEqual(a["both_pct"],100)
        self.assertEqual(a["google_p50_ms"],95)
        self.assertIsNone(a["google_connect_p50_ms"])
        self.assertIsNone(a["icmp_loss_pct"])

    def test_missing_db_is_read_only_and_unknown(self):
        missing=Path(self.temp.name,"no.sqlite3")
        self.assertIsNone(q.rank(missing,NODES)[0]["score"])
        self.assertFalse(missing.exists())
        self.assertEqual(q.detail(missing,"a")["samples"],[])


class IcmpTests(unittest.TestCase):
    def mock_ping(self,out="",err="",rc=0):
        return subprocess.CompletedProcess(["ping"],rc,out,err)

    def test_bound_explicit_numeric_ip_partial_and_rtt(self):
        with mock.patch.object(q.subprocess,"run",return_value=self.mock_ping(
            "3 packets transmitted, 2 received, 33.333% packet loss\nrtt min/avg/max/mdev = 1.0/2.0/3.0/0.5 ms"
        )) as ping:
            result=q.icmp_probe("192.0.2.55","wlo1")
        self.assertEqual((result["status"],result["tx"],result["rx"]),("ok",3,2))
        self.assertEqual((result["loss_pct"],result["rtt_avg_ms"],result["rtt_jitter_ms"]),(33.33,2,.5))
        args=ping.call_args.args[0]
        self.assertIn("-I",args);self.assertEqual(args[args.index("-I")+1],"wlo1")
        self.assertEqual(args[-1],"192.0.2.55")
        self.assertNotIn("shell",ping.call_args.kwargs)
        self.assertNotIn("192.0.2.55",json.dumps(result))

    def test_no_reply_permission_unsupported_timeout_distinct(self):
        with mock.patch.object(q.subprocess,"run",return_value=self.mock_ping("3 packets transmitted, 0 received, 100% packet loss",rc=1)):
            r=q.icmp_probe("192.0.2.55","wlo1")
            self.assertEqual((r["status"],r["loss_pct"]),("no_reply",100))
        for failed,status in [(FileNotFoundError(),"unsupported"),(PermissionError(),"permission_denied"),
                              (subprocess.TimeoutExpired("ping",7),"timeout")]:
            with mock.patch.object(q.subprocess,"run",side_effect=failed):
                r=q.icmp_probe("192.0.2.55","wlo1")
                self.assertEqual(r["status"],status)
                self.assertIsNone(r["loss_pct"])
        with mock.patch.object(q.subprocess,"run",return_value=self.mock_ping(err="ping: socket: Operation not permitted",rc=2)):
            self.assertEqual(q.icmp_probe("192.0.2.55","wlo1")["status"],"permission_denied")

    def test_invalid_inputs_never_spawn(self):
        with mock.patch.object(q.subprocess,"run") as launch:
            for ip,iface,count in [("example.invalid","wlo1",3),("192.0.2.55","wlo1;cmd",3),
                                   ("192.0.2.55","wlo1",6),("fe80::1%wlo1","wlo1",3)]:
                with self.assertRaises(ValueError):
                    q.icmp_probe(ip,iface,count)
            launch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
