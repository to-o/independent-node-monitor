import json,os,pathlib,socket,sqlite3,tempfile,threading,unittest,urllib.request,urllib.error
import webapp

class WebTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=pathlib.Path(self.tmp.name);self.root.chmod(0o700)
        self.node={"id":"sample-node","name":"Synthetic node","factor":1.0,"port":22001}
        (self.root/"nodes.json").write_text(json.dumps([self.node]))
        (self.root/"campaign.json").write_text(json.dumps({"state":"running","interval_seconds":600,"planned_slots":144,"anchor_utc_epoch":1798620000,"deadline_utc_epoch":1798706400}))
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
    def test_validation_and_path_traversal(self):
        self.assertEqual(self.request("/api/jobs",{"sites":["https://example.invalid"]},auth=True)[0],400)
        self.assertEqual(self.request("/api/jobs",{"interval_minutes":0},auth=True)[0],400)
        self.assertEqual(self.request("/api/jobs/does-not-exist/rank")[0],404)
        self.assertEqual(self.request("/api/jobs/baseline/nodes/unknown")[0],404)
        self.assertEqual(self.request("/%2e%2e/core/config.yaml")[0],404)
if __name__=="__main__":unittest.main()
