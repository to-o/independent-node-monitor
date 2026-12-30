"""Offline tests. Import monitor only after redirecting state to a temporary fixture."""
import contextlib
import datetime as dt
import importlib
import io
import json
import os
from pathlib import Path
import runpy
import ssl
import tempfile
import unittest
from unittest import mock

SOURCE = Path(__file__).resolve().parents[1]
NODES = [
    dict(id="node-a", name="Synthetic A [1.0]", port=22001, factor=1),
    dict(id="node-b", name="Synthetic B [2.0]", port=22002, factor=2),
]
_import_state = tempfile.TemporaryDirectory()
Path(_import_state.name, "nodes.json").write_text(json.dumps(NODES))
with mock.patch.dict(os.environ, {
    "NODE_MONITOR_STATE": _import_state.name,
    "NODE_MONITOR_INTERFACE": "wlo1",
    "NODE_MONITOR_WIFI_PROFILE": "Synthetic Wi-Fi",
    "NODE_MONITOR_CLOCK_OFFSET": "0",
}):
    m = importlib.import_module("monitor")
try:
    import prepare
except ModuleNotFoundError as exc:
    if exc.name != "yaml":
        raise
    prepare = None


class Response:
    def __init__(self, status, body=b"", headers=None):
        self.status = status
        self.body = io.BytesIO(body)
        self.headers = headers or {}

    def read(self, size=-1):
        return self.body.read(size)

    def getheader(self, name, default=None):
        return self.headers.get(name, default)


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        patch = mock.patch.multiple(m, ROOT=self.root, DB=self.root / "db.sqlite3",
                                    CAMPAIGN=self.root / "campaign.json", NODES=NODES)
        patch.start()
        self.addCleanup(patch.stop)

    def simulate(self, site, code, body=b"", headers=None, **kwargs):
        conn = mock.Mock()
        conn.getresponse.return_value = Response(code, body, headers)
        with mock.patch.object(m, "paced"), mock.patch.object(m, "campaign_expired", return_value=False):
            with mock.patch.object(m.http.client, "HTTPSConnection", return_value=conn) as constructor:
                result = m.probe(NODES[0], site)
        constructor.assert_called_once_with("127.0.0.1", NODES[0]["port"], timeout=8, context=m.TLS)
        host = {"google": "www.google.com", "openai": "api.openai.com",
                "download": "speed.cloudflare.com"}[site]
        conn.set_tunnel.assert_called_once_with(host, 443)
        conn.close.assert_called_once()
        self.assertNotIn("Authorization", conn.request.call_args.kwargs["headers"])
        return result

    def test_google_status_and_body(self):
        self.assertEqual(self.simulate("google", 204)[3], "ok")
        self.assertNotEqual(self.simulate("google", 204, b"not empty")[3], "ok")
        self.assertNotEqual(self.simulate("google", 204, headers={"Location": "/else"})[3], "ok")
        self.assertNotEqual(self.simulate("google", 302)[3], "ok")
        self.assertNotEqual(self.simulate("google", 403)[3], "ok")

    def test_openai_semantic_classification(self):
        auth = b'{"error":{"message":"Missing API key"}}'
        self.assertEqual(self.simulate("openai", 401, auth)[3], "ok")
        self.assertNotEqual(self.simulate("openai", 401, b"<html>challenge</html>")[3], "ok")
        self.assertNotEqual(self.simulate("openai", 200, auth)[3], "ok")
        self.assertEqual(self.simulate("openai", 403)[3], "forbidden_or_region")
        self.assertEqual(self.simulate("openai", 429)[3], "rate_limited")

    def test_timeout_and_tls_errors(self):
        for exc, expected in [(TimeoutError(), "timeout"), (ssl.SSLError("synthetic"), "tls_error")]:
            with self.subTest(expected=expected), mock.patch.object(m, "paced"), \
                    mock.patch.object(m, "campaign_expired", return_value=False), \
                    mock.patch.object(m.http.client, "HTTPSConnection", side_effect=exc):
                self.assertEqual(m.probe(NODES[0], "google")[3], expected)

    def test_download_length_and_reserved_weight(self):
        with mock.patch.object(m, "SPEED_BYTES", 8):
            row = self.simulate("download", 200, b"abcdefgh")
            self.assertEqual((row[3], row[7], row[9]), ("ok", 8, 8))
            self.assertGreater(row[8], 0)
            for payload in (b"abc", b"abcdefghi"):
                self.assertEqual(self.simulate("download", 200, payload)[3], "wrong_length")
            self.assertEqual(self.simulate("download", 200, b"abcdefgh",
                                           {"Content-Encoding": "gzip"})[3], "encoded_body")
            self.assertNotEqual(self.simulate("download", 404)[3], "ok")

    def test_wifi_mismatch_is_not_ready(self):
        route = json.dumps([dict(dev="wlo1", prefsrc="192.0.2.23")])
        with mock.patch.object(m.subprocess, "check_output", side_effect=["Synthetic Wi-Fi", route]), \
                mock.patch.object(Path, "read_text", return_value="up"):
            self.assertEqual(m.wifi_ready()["device"], "wlo1")
        with mock.patch.object(m.subprocess, "check_output", return_value="Different Wi-Fi"), \
                mock.patch.object(Path, "read_text", return_value="up"):
            self.assertIsNone(m.wifi_ready())
        wrong_route = json.dumps([dict(dev="eth0", prefsrc="192.0.2.23")])
        with mock.patch.object(m.subprocess, "check_output", side_effect=["Synthetic Wi-Fi", wrong_route]), \
                mock.patch.object(Path, "read_text", return_value="up"):
            self.assertIsNone(m.wifi_ready())

    def test_corrected_clock_and_fixed_deadline(self):
        anchor = 1_800_000_000
        m.atomic_json(m.CAMPAIGN, dict(anchor_utc_epoch=anchor, anchor_boottime=100,
                                     boot_id=m.BOOT_ID, offset_seconds=28800,
                                     deadline_utc_epoch=anchor+86400))
        with mock.patch.object(m, "boottime", return_value=101), \
                mock.patch.object(m.time, "time", return_value=anchor + 100000):
            self.assertEqual(m.now_utc().timestamp(), anchor+1)
            self.assertFalse(m.campaign_expired())
        with mock.patch.object(m, "boottime", return_value=86500):
            self.assertTrue(m.campaign_expired())
        with mock.patch.object(m, "BOOT_ID", "new-boot"), \
                mock.patch.object(m.time, "time", return_value=anchor + 28800 + 25):
            self.assertEqual(m.now_utc().timestamp(), anchor+25)

    def test_ranking_excludes_invalid_and_unpaired_samples(self):
        now = dt.datetime(2027, 1, 1, tzinfo=dt.timezone.utc)
        stamp = now.isoformat(timespec="seconds")
        with contextlib.closing(m.db()) as conn, mock.patch.object(m, "now_utc", return_value=now):
            def sample(rid, node, site, status, ms=100):
                row = (node, site, stamp, status, 0, ms, ms, 0, None, 0, None, None, None, stamp)
                m.save(conn, rid, [row])
            for rid, status in [(1, "complete"), (2, "complete"), (3, "invalid")]:
                conn.execute("INSERT INTO rounds(id,start,status) VALUES(?,?,?)", (rid, stamp, status))
            for site in ("google", "openai"):
                sample(1, "node-a", site, "ok")
                sample(2, "node-a", site, "ok")
                sample(3, "node-a", site, "timeout")
            sample(1, "node-b", "google", "ok")
            sample(1, "node-b", "openai", "timeout")
            sample(2, "node-b", "google", "ok")  # incomplete, excluded
            ranks = m.ranking(conn)
            self.assertEqual([r["id"] for r in ranks], ["node-a", "node-b"])
            self.assertEqual((ranks[0]["rounds"], ranks[0]["both_ok"]), (2, 2))
            self.assertEqual((ranks[1]["rounds"], ranks[1]["max_failure_streak"]), (1, 1))
            self.assertIsNone(ranks[0]["download_mbps_median"])
            self.assertTrue(ranks[0]["provisional"])
            self.assertEqual(m.percentile([2, 8, 50], .95), 50)
            m.report(conn)
            self.assertTrue((self.root / "summary.json").exists())
            self.assertFalse((self.root / "samples.csv").exists())
            import quality
            expected = quality.rank(m.DB,NODES,None,sites=m.SITES)
            self.assertEqual(json.loads((self.root/"summary.json").read_text())["ranking"],expected)
            import csv
            with (self.root/"rank.csv").open(encoding="utf-8-sig") as f:
                reader=csv.DictReader(f)
                report=list(reader)
                self.assertEqual(reader.fieldnames,["job_id",*quality.RANK_COLUMNS])
            self.assertEqual([x["id"] for x in report],[x["id"] for x in expected])
            m.report(conn,export_samples=True)
            self.assertTrue((self.root / "samples.csv").exists())

    def test_no_new_probe_near_next_schedule_window(self):
        with mock.patch.object(m,"ROUND_DEADLINE",m.time.monotonic()+1), \
             mock.patch.object(m.http.client,"HTTPSConnection") as connection:
            self.assertIsNone(m.probe(NODES[0],"google"))
            connection.assert_not_called()

    def test_report_failure_does_not_change_committed_round(self):
        with contextlib.closing(m.db()) as conn:
            conn.execute("INSERT INTO rounds(id,start,status) VALUES(1,?,'complete')",(m.utc(),))
            conn.commit()
            with mock.patch.object(m,"report",side_effect=OSError("simulated disk failure")):
                m.safe_report(conn)
            self.assertEqual(conn.execute("SELECT status FROM rounds WHERE id=1").fetchone(),("complete",))

    def test_supervisor_expiry_keeps_existing_deadline_without_network(self):
        anchor = 1_800_000_000
        meta = dict(anchor_utc_epoch=anchor, anchor_boottime=100, raw_anchor_epoch=anchor,
                    offset_seconds=0, boot_id=m.BOOT_ID, deadline_utc_epoch=anchor+86400,
                    interval_seconds=600, planned_slots=144, state="running")
        m.atomic_json(m.CAMPAIGN, meta)
        end = dt.datetime.fromtimestamp(anchor+86400, dt.timezone.utc)
        with mock.patch.object(m, "now_utc", return_value=end), \
                mock.patch.object(m, "run") as run, mock.patch.object(m, "report"):
            runpy.run_path(str(SOURCE / "supervisor.py"))
            run.assert_not_called()
        stored = json.loads(m.CAMPAIGN.read_text())
        self.assertEqual(stored["deadline_utc_epoch"], anchor+86400)
        self.assertEqual(stored["state"], "complete")
        with contextlib.closing(m.db()) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM slots WHERE status='missed'").fetchone()[0], 144)
        with self.assertRaises(SystemExit) as stop:
            runpy.run_path(str(SOURCE / "supervisor.py"))
        self.assertEqual(stop.exception.code, 0)


@unittest.skipIf(prepare is None, "PyYAML dependency not installed")
class PrepareTests(unittest.TestCase):
    def node(self, name="Synthetic [1.5]", **kwargs):
        return dict(name=name, type="trojan", server="node.example.invalid",
                    port=443, password="SYNTHETIC_TEST_ONLY", **kwargs)

    def test_fixed_listener_dns_and_no_inherited_rules(self):
        src = dict(proxies=[self.node(), self.node("Other", network="grpc",
                       **{"grpc-opts": {"grpc-service-name": "fake"}}),
                       {"name": "Ignored", "type": "direct"}],
                   rules=["MATCH,DIRECT"], tun={"enable": True})
        cfg, nodes, skipped = prepare.build_config(src)
        self.assertEqual((len(nodes), skipped), (2, 1))
        self.assertEqual([n["factor"] for n in nodes], [1.5, 10.0])
        self.assertEqual([n["port"] for n in nodes], [22001, 22002])
        self.assertEqual(set(nodes[0]), {"id", "name", "port", "factor"})
        self.assertEqual([x["proxy"] for x in cfg["listeners"]], [n["id"] for n in nodes])
        self.assertTrue(all(x["listen"] == "127.0.0.1" for x in cfg["listeners"]))
        self.assertTrue(all(x["interface-name"] == "wlo1" for x in cfg["proxies"]))
        self.assertTrue(all(x.endswith("#wlo1") for x in cfg["dns"]["proxy-server-nameserver"]))
        self.assertEqual(cfg["rules"], ["MATCH,REJECT"])
        self.assertFalse(cfg["tun"]["enable"])

    def test_reject_chained_proxy_duplicate_bad_label_and_ports(self):
        cases = [
            ([self.node(**{"dialer-proxy": "OTHER"})], {}),
            ([self.node(), self.node()], {}),
            ([self.node(name="=1+1")], {}),
            ([self.node()], {"first_port": 21999}),
            ([self.node()], {"dns": ["127.0.0.53"]}),
            ([self.node()], {"interface": "lo"}),
        ]
        for proxies, options in cases:
            with self.subTest(options=options), self.assertRaises(prepare.InvalidConfiguration):
                prepare.build_config({"proxies": proxies}, **options)

    def test_reject_duplicate_yaml_key_without_echoing_secret(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "synthetic.yaml"
            source.write_text("proxies: []\nproxies: [SYNTHETIC_SECRET]\n")
            with self.assertRaises(prepare.InvalidConfiguration) as caught:
                prepare.prepare(source, root / "state")
            self.assertNotIn("SYNTHETIC_SECRET", str(caught.exception))
            self.assertFalse((root / "state").exists())

    def test_private_output_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "synthetic.yaml"
            source.write_text(prepare.yaml.safe_dump({"proxies": [self.node()]}))
            state = root / "state"
            self.assertEqual(prepare.prepare(source, state), (1, 0))
            for path in (state, state / "core"):
                self.assertEqual(path.stat().st_mode & 0o777, 0o700)
            for path in (state / "nodes.json", state / "core" / "config.yaml"):
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertNotIn("SYNTHETIC_TEST_ONLY", (state / "nodes.json").read_text())
            with self.assertRaises(prepare.InvalidConfiguration):
                prepare.prepare(source, state)
            with self.assertRaises(prepare.InvalidConfiguration):
                prepare.private_path(SOURCE / "private.yaml")


if __name__ == "__main__":
    unittest.main()
