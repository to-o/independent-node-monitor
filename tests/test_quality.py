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
        self.assertEqual({p["key"]:p["weight"] for p in parts}, {"dual_reliability":70,"fast_success":30})
        self.assertIsNone(a["download_volatility_pct"])
        self.assertEqual(a["score"],a["raw_score"])
        self.assertEqual(a["score"],100)
        self.assertIsNone(b["score"])
        self.assertEqual((a["elapsed_slots"],a["elapsed_coverage_pct"]),(2,50))
        self.assertEqual(a["schedule_progress_pct"],1.39)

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
        self.assertEqual(next(c["weight"] for c in a["score_components"] if c["key"]=="google_reliability"),70)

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
        self.assertEqual(a["score"],b["score"])
        self.assertEqual((a["evidence_level"], b["evidence_level"]),("sufficient","provisional"))
        self.assertEqual(q.rank(self.db,NODES,24)[0]["id"],"a")
        self.assertEqual(a["planned_coverage_pct"],100)

    def test_duplicate_slot_and_explicit_invalid_slot(self):
        self.round(1,0);self.pair(1,"a","timeout")
        self.round(2,0);self.pair(2,"a") # latest completed attempt for the same slot
        self.round(3,1,slot_status="invalid");self.pair(3,"a","timeout")
        a=self.rank(2)["a"]
        self.assertEqual((a["rounds"],a["both_pct"]),(1,100))

    def test_explicit_invalid_retry_does_not_resurrect_old_complete_round(self):
        self.round(1,0);self.pair(1,"a")
        self.round(2,0,"invalid");self.pair(2,"a","timeout","timeout")
        a=self.rank(3)["a"]
        self.assertEqual(a["rounds"],0)
        self.assertIsNone(a["score"])

    def test_latest_failure_streak_unknown_after_invalid_terminal_slot(self):
        self.round(1,0);self.pair(1,"a","timeout","timeout")
        self.round(2,1,"invalid");self.pair(2,"a")
        a=self.rank(3)["a"]
        self.assertEqual(a["max_failure_streak"],1)
        self.assertIsNone(a["latest_failure_streak"])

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
        self.assertEqual(a["icmp_loss_pct"],44.44)
        self.assertEqual((a["icmp_tx"],a["icmp_rx"],a["icmp_measured_samples"]),(9,5,3))
        self.assertFalse(a["icmp_all_no_reply"])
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

    def test_no_reply_only_has_known_nonresponse_and_no_rtt(self):
        self.round(1,0);self.pair(1,"a")
        self.conn.execute("INSERT INTO endpoint_probes VALUES(?,?,?,?,?,?,?,?,?)",
                          (1,"a","2026-01-01T00:00:00+00:00","no_reply",3,0,100,None,None))
        a=self.rank(1)["a"]
        self.assertEqual(a["icmp_no_reply_samples"],1)
        self.assertEqual(a["icmp_loss_pct"],100)
        self.assertEqual((a["icmp_tx"],a["icmp_rx"]),(3,0))
        self.assertTrue(a["icmp_all_no_reply"])
        self.assertIsNone(a["icmp_rtt_avg_ms"])
        self.assertEqual(a["icmp_samples"],0)
        self.assertIn("可能禁 ping",a["metrics"]["icmp"]["note"])

    def test_v2_fast_threshold_complete_pair_and_actual_coverage(self):
        for rid in range(1,11):
            stamp=f"2026-01-01T{rid:02d}:00:00+00:00"
            self.round(rid,rid-1,stamp=stamp)
            self.sample(rid,"a","google",total=2000,stamp=stamp)
            self.sample(rid,"a","openai",status="forbidden_or_region" if rid==10 else "ok",
                        total=2001 if rid==9 else 100,stamp=stamp)
        self.round(11,10,"running");self.pair(11,"a","timeout","timeout")
        self.round(12,11,"invalid");self.pair(12,"a","timeout","timeout")
        self.round(13,0,kind="download");self.sample(13,"a","download",status="timeout")
        self.round(14,1,kind="download");self.sample(14,"a","download",speed=100)
        self.round(15,2,kind="download");self.sample(15,"a","download",speed=120)
        self.conn.commit()
        a=q.rank(self.db,NODES,144,elapsed_slots=20)[0]
        self.assertEqual(a["score_version"],2)
        self.assertEqual((a["selected_success_pct"],a["fast_success_pct"],a["score"]),(90,80,87))
        self.assertEqual(a["elapsed_coverage_pct"],50)
        self.assertEqual(a["elapsed_slots"],20)
        self.assertEqual(a["schedule_progress_pct"],13.89)
        self.assertEqual(a["score"],q.rank(self.db,NODES,24)[0]["score"])
        self.assertEqual((a["download_attempts"],a["download_samples"],a["download_mbps_median"]),(3,2,110))
        self.assertIsNone(a["download_volatility_pct"])
        self.assertEqual(a["download_state"],"reference")
        detail=q.detail(self.db,"a",144,node_meta=NODES[0],elapsed_slots=20)
        self.assertEqual(detail["score"],a["score"])
        self.assertEqual(sum(h["rounds"] for h in detail["hourly"]),10)
        self.assertEqual(detail["hourly"][9]["rounds"],1)
        self.assertEqual(detail["hourly"][18]["ok"],0)
        self.assertEqual(detail["hourly_timezone"],"UTC+08:00")
        self.assertEqual(sum(r["included_in_score"] for r in detail["samples"]),20)
        self.assertIn(dict(site="openai",status="forbidden_or_region",count=1),detail["failures"])
        self.assertEqual(q.details(self.db,NODES,144,elapsed_slots=20)[0],detail)
        self.assertFalse(a["metrics"]["google"]["total"]["p95_reliable"])
        self.assertFalse(a["metrics"]["google"]["total"]["p99_reliable"])

    def test_missing_latency_not_scored_but_status_remains(self):
        self.round(1,0);self.pair(1,"a")
        self.conn.execute("UPDATE samples SET ms=NULL WHERE round_id=1 AND node='a' AND site='openai'")
        self.round(2,1);self.pair(2,"a","timeout","ok")
        self.conn.execute("UPDATE samples SET ms=NULL WHERE round_id=2 AND node='a' AND site='google'")
        a=self.rank(2)["a"]
        self.assertEqual((a["rounds"],a["both_pct"],a["scored_rounds"],a["score"]),(2,50,1,0))
        d=q.detail(self.db,"a",2)
        self.assertEqual([r["included_in_score"] for r in d["samples"]],[False,False,True,True])

    def test_download_failure_not_zero_throughput_and_not_business_score(self):
        self.round(1,0);self.pair(1,"a");self.pair(1,"b")
        self.round(2,0,kind="download");self.sample(2,"a","download","timeout")
        a,b=self.rank(151)["a"],self.rank(151)["b"]
        self.assertEqual(a["score"],b["score"])
        self.assertEqual(a["download_state"],"no_success")
        self.assertEqual(a["download_success_pct"],0)
        self.assertIsNone(a["download_mbps_median"])
        self.assertEqual(b["download_state"],"not_measured")
        self.assertIsNone(b["download_success_pct"])

    def test_elapsed_slot_count_wall_clock_boundary(self):
        meta=dict(anchor_utc_epoch=1000,deadline_utc_epoch=2500,interval_seconds=600,planned_slots=3)
        self.assertEqual([q.elapsed_slot_count(meta,t) for t in (999,1000,1599,1600,2499,2500,2600)],
                         [0,0,0,1,2,3,3])
        self.assertIsNone(q.elapsed_slot_count({},2000))

    def test_diagnostics_optional_and_safe_fields_only(self):
        self.conn.executescript("""
            CREATE TABLE local_baseline(round_id INTEGER,stamp TEXT,status TEXT,signal_pct REAL,
                 gateway_status TEXT,gateway_tx INTEGER,gateway_rx INTEGER,private_ssid TEXT);
            CREATE TABLE node_dns(round_id INTEGER,node TEXT,stamp TEXT,status TEXT,dns_ms REAL,
                 attempts INTEGER,address_count INTEGER,secret_endpoint TEXT);
        """)
        self.round(1,0);self.pair(1,"a")
        self.round(2,1);self.pair(2,"a")
        self.round(3,2,"invalid");self.pair(3,"a","timeout","timeout")
        stamp="2026-01-01T00:00:00+00:00"
        self.conn.execute("INSERT INTO local_baseline VALUES(1,?,'ok',80,'ok',3,3,'PRIVATE_SSID')",(stamp,))
        self.conn.executemany("INSERT INTO node_dns VALUES(?,?,?,?,?,?,?,?)",[
            (1,"a",stamp,"ok",40,1,2,"PRIVATE_ENDPOINT"),
            (2,"a",stamp,"literal_ip",None,0,1,"PRIVATE_ENDPOINT"),
            (3,"a",stamp,"timeout",3000,1,0,"PRIVATE_ENDPOINT")])
        self.conn.commit()
        d=q.detail(self.db,"a",3)
        self.assertEqual((len(d["local_baseline"]),len(d["node_dns"])),(1,3))
        self.assertEqual(d["metrics"]["dns"]["success_pct"],100)
        self.assertEqual(d["metrics"]["dns"]["attempts"],1)
        self.assertFalse(d["node_dns"][-1]["valid_round"])
        self.assertNotIn("PRIVATE_SSID",json.dumps(d))
        self.assertNotIn("PRIVATE_ENDPOINT",json.dumps(d))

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
