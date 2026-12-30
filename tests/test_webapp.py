from contextlib import closing
import csv, datetime as dt, io, json,os,pathlib,socket,sqlite3,tempfile,threading,unittest,urllib.request,urllib.error
import webapp
import jobs, quality

class WebTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=pathlib.Path(self.tmp.name);self.root.chmod(0o700)
        self.node={"id":"sample-node","name":"Synthetic node","factor":1.0,"port":22001}
        (self.root/"nodes.json").write_text(json.dumps([self.node]))
        (self.root/"campaign.json").write_text(json.dumps({"state":"running","interval_seconds":600,"planned_slots":144,"anchor_utc_epoch":1798620000,"deadline_utc_epoch":1798706400}))
        jobs.atomic_json(self.root/".runtime-version.json", {"version":"a"*32})
        self.token="synthetic-administration-token"
        self.s=webapp.make_server("127.0.0.1",0,self.root,self.token)
        self.t=threading.Thread(target=self.s.serve_forever,daemon=True);self.t.start()
        self.url="http://127.0.0.1:"+str(self.s.server_port)
    def tearDown(self):
        self.s.shutdown();self.s.server_close();self.t.join(timeout=2);self.tmp.cleanup()
    def request(self,path,body=None,auth=False,origin=None):
        headers={}
        if auth:headers["Authorization"]="Bearer "+self.token
        if origin:headers["Origin"]=origin
        if body is not None:headers["Content-Type"]="application/json"
        q=urllib.request.Request(self.url+path,headers=headers,data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(q,timeout=3) as r:return r.status,json.load(r)
        except urllib.error.HTTPError as e:return e.code,json.load(e)
    def test_readonly_baseline_status(self):
        code,p=self.request("/api/status")
        self.assertEqual(code,200);self.assertEqual(p["active_id"],"baseline")
        self.assertEqual(p["jobs"][0]["planned_slots"],144)
        self.assertEqual(p["inventory"],[{k:self.node[k] for k in ("id","name","factor")}])
        self.assertEqual(self.request("/api/jobs/baseline/rank")[0],200)
        self.assertEqual(self.request("/api/jobs/baseline/nodes/sample-node")[0],200)
    def test_baseline_download_interval_updates_from_metadata(self):
        p=self.root/"campaign.json"; m=json.loads(p.read_text())
        m["legacy_download_interval_seconds"]=1800
        m["legacy_download_changed_utc"]="2026-12-30T12:10:00+00:00"
        p.write_text(json.dumps(m))
        code,result=self.request("/api/status")
        self.assertEqual(code,200)
        cfg=result["jobs"][0]["config"]
        self.assertEqual(cfg["interval_minutes"],10)
        self.assertEqual(cfg["download_interval_minutes"],30)
        self.assertEqual(cfg["download_changed_utc"],m["legacy_download_changed_utc"])
    def test_job_create_stop_and_download_default(self):
        self.assertEqual(self.request("/api/jobs",{})[0],401)
        self.assertEqual(self.request("/api/jobs",{},auth=True,origin="https://example.invalid")[0],401)
        code,p=self.request("/api/jobs",{"name":"lab","budget_mib":16},auth=True)
        self.assertEqual(code,201);self.assertEqual(p["status"],"queued")
        self.assertEqual(p["config"]["interval_minutes"],10)
        self.assertEqual(p["config"]["download_interval_minutes"],30)
        self.assertEqual(p["config"]["download_budget_mib"],16)
        self.assertEqual(p["name"],"lab")
        self.assertEqual(self.request("/api/jobs/"+p["id"]+"/rank")[0],200)
        code,p=self.request("/api/jobs/"+p["id"]+"/stop",{},auth=True)
        self.assertEqual(code,200);self.assertEqual(p["status"],"stopped")
        self.assertEqual(self.request("/api/jobs/baseline/stop",{},auth=True)[0],409)
    def test_old_baseline_stopped_selects_new_queued_task(self):
        p=self.root/"campaign.json";m=json.loads(p.read_text());m.update(state="stopped",stopped_utc="2026-12-30T12:29:00+00:00");p.write_text(json.dumps(m))
        code,job=self.request("/api/jobs",{"name":"new test"},auth=True);self.assertEqual(code,201)
        _,result=self.request("/api/status");self.assertEqual(result["jobs"][0]["status"],"stopped")
        self.assertEqual(result["active_id"],job["id"])
        self.assertEqual(result["jobs"][0]["finished_utc"],m["stopped_utc"])
    def test_default_is_most_recent_completed_task(self):
        p=self.root/"campaign.json"
        m=json.loads(p.read_text());m.update(state="complete",completed_utc="2026-12-30T20:00:00+00:00")
        p.write_text(json.dumps(m))
        _,job=self.request("/api/jobs",{"name":"newer"},auth=True)
        self.assertEqual(self.request("/api/status")[1]["active_id"],job["id"])
        job_path=self.root/"jobs"/job["id"]/"job.json"
        j=json.loads(job_path.read_text());j.update(status="completed",finished_utc="2026-12-31T23:00:00+00:00")
        job_path.write_text(json.dumps(j))
        self.assertEqual(self.request("/api/status")[1]["active_id"],job["id"])
    def test_next_schedule_not_replay_elapsed_and_legacy_batch(self):
        p=self.root/"schedule.sqlite3"
        with closing(sqlite3.connect(p)) as con, con:
            con.executescript("CREATE TABLE slots(slot INTEGER,status TEXT); INSERT INTO slots VALUES(0,'complete'),(1,'running');")
        self.assertEqual(webapp.next_period(p,"slots",0,14400,600,610)["state"],"running")
        self.assertEqual(webapp.next_period(p,"slots",0,14400,1800,610,legacy_step=600)["planned_utc"],webapp.iso_epoch(1800))
        self.assertEqual(webapp.next_period(p,"slots",0,14400,1800,1801,legacy_step=600)["state"],"due")
        self.assertEqual(webapp.next_period(p,"slots",0,14400,1800,14400)["state"],"none")
    def test_csv_evidence_and_privacy(self):
        p=self.root/"monitor.sqlite3"
        with closing(sqlite3.connect(p)) as con, con:
            con.executescript("""
            CREATE TABLE rounds(id INTEGER,slot INTEGER,kind TEXT,status TEXT,start TEXT,end TEXT,note TEXT,network TEXT);
            CREATE TABLE samples(round_id INTEGER,node TEXT,site TEXT,status TEXT,stamp TEXT,ms REAL,http INTEGER,ttfb REAL,bytes INTEGER,mbps REAL);
            CREATE TABLE slots(slot INTEGER,status TEXT,round_id INTEGER,planned_utc TEXT,actual_utc TEXT,note TEXT,network TEXT);
            CREATE TABLE local_baseline(round_id INTEGER,status TEXT,stamp TEXT,signal_pct REAL,dns_status TEXT,dns_ms REAL,secret TEXT);
            CREATE TABLE node_dns(round_id INTEGER,node TEXT,status TEXT,stamp TEXT,dns_ms REAL,attempts INTEGER,address_count INTEGER,server TEXT);
            INSERT INTO rounds VALUES(1,0,'legacy','complete','2026-12-30T12:00:00+00:00','2026-12-30T12:00:10+00:00','hidden-password','private-SSID');
            INSERT INTO rounds VALUES(2,1,'legacy','invalid','2026-12-30T12:10:00+00:00','2026-12-30T12:10:10+00:00','hidden-password','private-SSID');
            INSERT INTO slots VALUES(0,'complete',1,'2026-12-30T12:00:00+00:00','2026-12-30T12:00:00+00:00','private-note','private-SSID');
            INSERT INTO slots VALUES(1,'invalid',2,'2026-12-30T12:10:00+00:00','2026-12-30T12:10:00+00:00','private-note','private-SSID');
            INSERT INTO slots VALUES(2,'wifi_unavailable',null,'2026-12-30T12:20:00+00:00',null,'private-note','private-SSID');
            INSERT INTO samples VALUES(1,'sample-node','google','ok','2026-12-30T12:00:01+00:00',300,204,250,0,null);
            INSERT INTO samples VALUES(1,'sample-node','openai','ok','2026-12-30T12:00:02+00:00',400,401,350,40,null);
            INSERT INTO samples VALUES(2,'sample-node','google','timeout','2026-12-30T12:10:10+00:00',10000,0,null,0,null);
            INSERT INTO local_baseline VALUES(1,'ok','2026-12-30T12:00:00+00:00',80,'ok',12,'secret-forbidden');
            INSERT INTO node_dns VALUES(1,'sample-node','ok','2026-12-30T12:00:00+00:00',8,1,2,'192.0.2.10');
            """)
        _,detail=self.request("/api/jobs/baseline/nodes/sample-node")
        self.assertEqual(len(detail["local_baseline"]),1)
        self.assertEqual(len(detail["node_dns"]),1)
        self.assertEqual(detail["node"]["score_version"],quality.SCORE_VERSION)
        for kind in ("rank","samples","slots","endpoint","local_baseline","node_dns"):
            with urllib.request.urlopen(self.url+"/api/jobs/baseline/export.csv?kind="+kind) as r:
                self.assertIn("baseline-",r.headers["Content-Disposition"])
                self.assertTrue(r.headers["Content-Disposition"].endswith("-"+kind+'.csv"'))
                body=r.read().decode("utf-8-sig")
            for forbidden in ("hidden-password","private-SSID","private-note","secret-forbidden","192.0.2.10"):
                self.assertNotIn(forbidden,body)
            rows=list(csv.DictReader(io.StringIO(body)))
            if kind!="endpoint":
                self.assertTrue(rows)
                self.assertEqual(rows[0]["score_version"],str(quality.SCORE_VERSION))
                self.assertEqual(rows[0]["job_id"],"baseline")
            if kind=="samples":
                self.assertEqual(len(rows),3)
                self.assertEqual(sum(row["included_in_score"]=="True" for row in rows),2)
                invalid=next(row for row in rows if row["round_id"]=="2")
                self.assertEqual(invalid["included_in_score"],"False")
                self.assertEqual(invalid["excluded_reason"],"invalid")
            if kind=="slots":
                self.assertEqual(len(rows),3);self.assertEqual(rows[-1]["excluded_reason"],"wifi_unavailable")
    def test_tls_requires_key_and_cert_together(self):
        with self.assertRaises(ValueError):webapp.make_server("127.0.0.1",0,self.root,tls_cert="missing.pem")
    def test_validation_and_path_traversal(self):
        self.assertEqual(self.request("/api/jobs",{"sites":["https://example.invalid"]},auth=True)[0],400)
        self.assertEqual(self.request("/api/jobs",{"interval_minutes":0},auth=True)[0],400)
        self.assertEqual(self.request("/api/jobs/does-not-exist/rank")[0],404)
        self.assertEqual(self.request("/api/jobs/baseline/nodes/unknown")[0],404)
        self.assertEqual(self.request("/%2e%2e/core/config.yaml")[0],404)
if __name__=="__main__":unittest.main()
