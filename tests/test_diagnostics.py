import pathlib,sqlite3,tempfile,time,unittest
from contextlib import closing
from unittest.mock import patch
import diagnostics as d
import network_metrics as nm
class DiagnosticsTests(unittest.TestCase):
    def test_deadline_no_dns_socket(self):
        with patch.object(nm.socket,"socket") as sock:
            r=nm.resolve_ipv4_observation("example.com","wlo1",["192.0.2.53"],deadline=time.monotonic()-1)
            self.assertEqual(r["status"],"not_sampled");sock.assert_not_called()
    def test_dns_literals_have_no_dns_latency(self):
        r=nm.resolve_ipv4_observation("203.0.113.1","wlo1",[])
        self.assertEqual(r["status"],"literal_ip");self.assertIsNone(r["dns_ms"])
    def test_collect_node_dns_dedup_and_no_addresses(self):
        with tempfile.TemporaryDirectory() as td:
            p=pathlib.Path(td)/"db";nodes=[{"id":"a"},{"id":"b"}]
            result={"status":"ok","ip":"203.0.113.1","dns_ms":21.5,"attempts":1,"address_count":2}
            with patch.object(nm,"node_hosts",return_value=[("a","example.com"),("b","example.com")]),patch.object(nm,"dns_servers",return_value=[]),patch.object(nm,"resolve_ipv4_observation",return_value=result) as f:
                self.assertEqual(d.collect_node_dns("private",nodes,"wlo1",p,1),2);self.assertEqual(f.call_count,1)
            with closing(sqlite3.connect(p)) as c:
                rows=c.execute("SELECT * FROM node_dns").fetchall()
                self.assertEqual(len(rows),2);self.assertEqual(rows[0][4],21.5)
                self.assertNotIn("203.0.113.1",str(rows));self.assertNotIn("example.com",str(rows))
    def test_local_baseline_preserves_no_reply(self):
        with tempfile.TemporaryDirectory() as td:
            p=pathlib.Path(td)/"db"
            state=dict(signal_pct=71,rssi_dbm=-65,link_rate_mbps=100,channel=6)
            with patch.object(d,"radio_snapshot",return_value=state),patch.object(d,"_gateway",return_value="192.0.2.1"),patch.object(d.pathlib.Path,"read_text",return_value="up"),patch.object(nm,"dns_servers",return_value=[]),patch.object(nm,"resolve_ipv4_observation",return_value={"status":"ok","dns_ms":12}),patch.object(d.quality,"icmp_probe",return_value={"status":"no_reply","tx":3,"rx":0,"loss_pct":100}),patch.object(nm,"_stamp",return_value="2026-01-01T00:00:00+00:00"):
                r=d.collect_local_baseline(p,1,"wlo1")
                self.assertEqual(r["gateway_status"],"no_reply"); self.assertEqual(r["status"],"ok")
                self.assertEqual(r["signal_pct"],71);self.assertNotIn("192.0.2.1",str(r))
if __name__=="__main__":unittest.main()
