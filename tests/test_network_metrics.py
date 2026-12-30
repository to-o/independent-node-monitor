from contextlib import closing
import json,pathlib,sqlite3,struct,tempfile,unittest
from unittest.mock import patch
import network_metrics as nm
class NetworkMetricsTests(unittest.TestCase):
    def test_parse_dns_response(self):
        qid=123;name=nm._encode_name("example.com")
        data=struct.pack("!6H",qid,0x8180,1,1,0,0)+name+struct.pack("!HH",1,1)+b"\xc0\x0c"+struct.pack("!HHIH",1,1,30,4)+b"\xcb\x00\x71\x0a"
        self.assertEqual(nm.parse_a_response(data,qid),["203.0.113.10"])
        with self.assertRaises(ValueError):nm.parse_a_response(data,124)
        with self.assertRaises(ValueError):nm.parse_a_response(data[:-1],qid)
    def test_literal_no_dns_lookup(self):
        self.assertEqual(nm.resolve_ipv4("203.0.113.1","wlo1",[]),"203.0.113.1")
        self.assertIsNone(nm.resolve_ipv4("2001:db8::1","wlo1",[]))
        self.assertIsNone(nm.resolve_ipv4("example.com","wlo1",[]))
    def test_dedupe_and_no_endpoint_persistence(self):
        with tempfile.TemporaryDirectory() as td:
            p=pathlib.Path(td)
            (p/"config.yaml").write_text("proxies:\n - name: sample-a\n   server: 203.0.113.1\n - name: sample-b\n   server: 203.0.113.1\n")
            nodes=[{"id":"a","name":"sample-a"},{"id":"b","name":"sample-b"}]
            result=dict(status="ok",tx=3,rx=2,loss_pct=33.333,rtt_avg_ms=100,rtt_jitter_ms=5)
            with patch.object(nm,"dns_servers",return_value=[]),patch.object(nm.quality,"icmp_probe",return_value=result) as ping:
                self.assertEqual(nm.collect_endpoints(p/"config.yaml",nodes,"wlo1",p/"d.sqlite",1),2)
                self.assertEqual(ping.call_count,1)
            with closing(sqlite3.connect(p/"d.sqlite")) as c:
                rows=c.execute("SELECT * FROM endpoint_probes").fetchall();self.assertEqual(len(rows),2);self.assertEqual(rows[0][4:6],(3,2))
                self.assertNotIn("203.0.113.1",str(rows))
if __name__=="__main__":unittest.main()
