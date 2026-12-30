"""Local-only node quality dashboard. This service never runs a proxy or probe."""
from __future__ import annotations
import argparse, csv, datetime as dt, hmac, io, json, mimetypes, os, pathlib, re, sqlite3, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, unquote, parse_qs
from contextlib import closing

CODE = pathlib.Path(__file__).resolve().parent
STATIC = CODE / "web"
BASELINE = "baseline"
ID_RE = re.compile(r"^[a-zA-Z0-9_-]{1,80}$")
SAMPLE_COLUMNS = ("round_id","node","site","stamp","status","http","ms","ttfb","bytes","mbps","weighted","connect_ms","body_ms","error_kind","raw_utc")
DEFAULT_CONFIG = {"interval_minutes":10,"download_interval_minutes":10,"duration_hours":24,"download_bytes":1048576,"download_budget_mib":160,"sites":["google","openai"],"legacy_download_rotation":True}
class NotFound(Exception): pass
def json_file(path, default=None):
    try: return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError,json.JSONDecodeError): return default

def iso_epoch(value):
    try:return dt.datetime.fromtimestamp(float(value),dt.timezone.utc).isoformat(timespec="seconds")
    except (TypeError,ValueError,OverflowError):return None

def open_readonly(path):
    c=sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=3)
    c.row_factory=sqlite3.Row
    c.execute("PRAGMA query_only=ON")
    return c

def counts(path,table="slots"):
    if not path.is_file():return {}
    try:
        with closing(open_readonly(path)) as c:
            return dict(c.execute(f"SELECT status,count(*) FROM {table} GROUP BY status"))
    except sqlite3.Error:return {}

def csv_safe(v):
    return "'"+v if isinstance(v,str) and v.lstrip().startswith(("=","+","-","@","\t","\r","\n")) else v
class Dashboard:
    def __init__(self,root,token=None):
        from jobs import JobStore
        self.root=pathlib.Path(root).resolve()
        self.store=JobStore(self.root)
        self.token=token
    def inventory(self):
        rows=json_file(self.root/"nodes.json",[]) or []
        return [{"id":str(n["id"]),"name":str(n["name"]),"factor":float(n.get("factor",1))} for n in rows if isinstance(n,dict) and "id" in n and "name" in n]
    def baseline(self):
        campaign=json_file(self.root/"campaign.json")
        if not isinstance(campaign,dict):return None
        config=dict(DEFAULT_CONFIG)
        config["node_ids"]=[n["id"] for n in self.inventory()]
        config["interval_minutes"]=campaign.get("interval_seconds",600)/60
        config["download_interval_minutes"]=campaign.get("legacy_download_interval_seconds",campaign.get("interval_seconds",600))/60
        if campaign.get("legacy_download_changed_utc"):config["download_changed_utc"]=campaign["legacy_download_changed_utc"]
        planned=campaign.get("planned_slots",144)
        start=iso_epoch(campaign.get("anchor_utc_epoch"));end=iso_epoch(campaign.get("deadline_utc_epoch"))
        status="completed" if campaign.get("state")=="complete" else "running"
        return {"id":BASELINE,"name":"既有24小时测试","status":status,"config":config,
                "slots":counts(self.root/"monitor.sqlite3"),"download_slots":{},
                "planned_slots":planned,"start":start,"end":end,"is_baseline":True}
    def job_state_path(self,job_id):
        if job_id==BASELINE:
            if not self.baseline():raise NotFound()
            return self.root
        if not ID_RE.fullmatch(job_id):raise NotFound()
        try:p=self.store.job_path(job_id)
        except (ValueError,KeyError,FileNotFoundError):raise NotFound()
        p=pathlib.Path(p).resolve()
        if not p.is_relative_to((self.root/"jobs").resolve()) or not p.is_dir():raise NotFound()
        return p
    def enrich(self,job):
        if not isinstance(job,dict) or not job.get("id"):raise NotFound()
        job=dict(job);p=self.job_state_path(job["id"]);c=job.get("config",{}) or {};job["name"]=job.get("name") or c.get("name") or "节点稳定性测试"
        meta=json_file(p/"campaign.json",{}) or {}
        planned=meta.get("planned_slots")
        if planned is None:
            try:planned=int((float(c["duration_hours"])*60 + float(c["interval_minutes"])-1)//float(c["interval_minutes"]))
            except (KeyError,TypeError,ValueError,ZeroDivisionError):planned=None
        job["planned_slots"]=planned;job["slots"]=counts(p/"monitor.sqlite3");job["download_slots"]=counts(p/"monitor.sqlite3","download_slots");job["start"]=iso_epoch(meta.get("anchor_utc_epoch")) or job.get("started_utc");job["end"]=iso_epoch(meta.get("deadline_utc_epoch")) or job.get("finished_utc");job["is_baseline"]=False
        return job
    def job(self,job_id):
        if job_id==BASELINE:
            row=self.baseline()
            if row:return row
            raise NotFound()
        if not ID_RE.fullmatch(job_id):raise NotFound()
        try:return self.enrich(self.store.get(job_id))
        except (KeyError,ValueError,FileNotFoundError):raise NotFound()
    def status(self):
        rows=[]
        base=self.baseline()
        if base:rows.append(base)
        for job in self.store.list():
            try:rows.append(self.enrich(job))
            except NotFound:continue
        active=next((r["id"] for r in rows if r["status"] in ("running","stopping")),None)
        if not active:active=next((r["id"] for r in rows if r["status"]=="queued"),None) or (rows[0]["id"] if rows else None)
        from jobs import utc
        return {"jobs":rows,"active_id":active,"inventory":self.inventory(),"write_enabled":bool(self.token),"server_now":utc(self.root)}
    def job_inventory(self,job):
        # Don't load raw proxy configuration. A snapshot of safe labels exists for
        # jobs started by the worker; queued jobs are filtered against current metadata.
        path=self.job_state_path(job["id"])
        data=json_file(path/"nodes.json",None)
        if data is None:
            selected=job.get("config",{}).get("node_ids")
            return [n for n in self.inventory() if not selected or n["id"] in selected]
        return [{"id":str(n["id"]),"name":str(n["name"]),"factor":float(n.get("factor",1))} for n in data if "id" in n and "name" in n]
    def ranking(self,job_id):
        import quality
        job=self.job(job_id);path=self.job_state_path(job_id)/"monitor.sqlite3";nodes=self.job_inventory(job)
        if not path.is_file():return {"job":job,"nodes":[]}
        rows=quality.rank(path,nodes,job.get("planned_slots"),sites=job.get("config",{}).get("sites"))
        return {"job":job,"nodes":rows}
    def detail(self,job_id,node_id):
        import quality
        if not ID_RE.fullmatch(node_id):raise NotFound()
        job=self.job(job_id);node=next((n for n in self.job_inventory(job) if n["id"]==node_id),None)
        if node is None:raise NotFound()
        p=self.job_state_path(job_id)/"monitor.sqlite3"
        if not p.is_file():return {"node":node,"samples":[],"slots":[],"job":job}
        rows=quality.detail(p,node_id,job.get("planned_slots"),sites=job.get("config",{}).get("sites"),node_meta=node)
        metrics={k:v for k,v in rows.items() if k not in ("samples","slots","endpoint_probes","node","job")}
        existing=rows.get("node")
        if isinstance(existing,dict):metrics.update(existing)
        return {"node":{**metrics,**node},"samples":rows.get("samples",[]),"slots":rows.get("slots",[]),"endpoint_probes":rows.get("endpoint_probes",[]),"job":job}
    def export(self,job_id,kind):
        job=self.job(job_id);out=io.StringIO();w=csv.writer(out)
        if kind=="rank":
            rows=self.ranking(job_id)["nodes"]
            if rows:
                columns=[k for k,v in rows[0].items() if not isinstance(v,(dict,list,tuple))]
                w.writerow(columns)
                for row in rows:w.writerow([csv_safe(row.get(k)) for k in columns])
        elif kind in ("samples","endpoint"):
            labels={x["id"]:x["name"] for x in self.job_inventory(job)}
            p=self.job_state_path(job_id)/"monitor.sqlite3"
            if p.is_file():
                with closing(open_readonly(p)) as c:
                    table="samples" if kind=="samples" else "endpoint_probes";columns=SAMPLE_COLUMNS if kind=="samples" else ("round_id","node","stamp","status","tx","rx","loss_pct","rtt_avg_ms","rtt_jitter_ms");cols={x[1] for x in c.execute("PRAGMA table_info("+table+")")};allowed=[x for x in columns if x in cols]
                    if allowed:
                        w.writerow(["node_name"]+allowed)
                        for row in c.execute("SELECT "+",".join(allowed)+" FROM "+table+" ORDER BY round_id,node"):
                            w.writerow([csv_safe(labels.get(row["node"],row["node"]))]+[csv_safe(row[k]) for k in allowed])
        else:raise NotFound()
        return out.getvalue().encode("utf-8-sig")
class Handler(BaseHTTPRequestHandler):
    server_version="NodeMonitor"
    protocol_version="HTTP/1.0"
    def send_bytes(self,code,data,mime,extra=None):
        self.send_response(code);self.send_header("Content-Type",mime);self.send_header("Content-Length",str(len(data)))
        self.send_header("Cache-Control","no-store");self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Content-Security-Policy","default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header("Referrer-Policy","no-referrer")
        for k,v in (extra or {}).items():self.send_header(k,v)
        self.end_headers()
        if self.command!="HEAD":self.wfile.write(data)
    def send_json(self,code,obj):
        self.send_bytes(code,json.dumps(obj,ensure_ascii=False,allow_nan=False).encode(),"application/json; charset=utf-8")
    def log_message(self,fmt,*args):
        # No URL query strings, authorization headers, request body, config or credentials.
        sys.stderr.write("dashboard %s %s\n"%(self.command,urlsplit(self.path).path[:150]))
    @property
    def app(self):return self.server.app
    def do_HEAD(self):self.do_GET()
    def do_GET(self):
        try:
            url=urlsplit(self.path);path=unquote(url.path)
            if path=="/api/status":return self.send_json(200,self.app.status())
            m=re.fullmatch(r"/api/jobs/([a-zA-Z0-9_-]+)/rank",path)
            if m:return self.send_json(200,self.app.ranking(m[1]))
            m=re.fullmatch(r"/api/jobs/([a-zA-Z0-9_-]+)/nodes/([a-zA-Z0-9_-]+)",path)
            if m:return self.send_json(200,self.app.detail(m[1],m[2]))
            m=re.fullmatch(r"/api/jobs/([a-zA-Z0-9_-]+)/export.csv",path)
            if m:return self.send_bytes(200,self.app.export(m[1],parse_qs(url.query).get("kind",["rank"])[0]),"text/csv; charset=utf-8",{"Content-Disposition":'attachment; filename="node-monitor.csv"'})
            static_names={"/":"index.html","/index.html":"index.html","/app.js":"app.js","/style.css":"style.css"}
            if path in static_names:
                p=STATIC/static_names[path]
                if not p.is_file():raise NotFound()
                mime=mimetypes.guess_type(str(p))[0] or "application/octet-stream"
                return self.send_bytes(200,p.read_bytes(),mime+"; charset=utf-8")
            raise NotFound()
        except NotFound:return self.send_json(404,{"error":"未找到请求的资源"})
        except (sqlite3.Error,ValueError,TypeError,KeyError):return self.send_json(503,{"error":"数据正在更新或不可用，请稍后重试"})
        except Exception:return self.send_json(500,{"error":"服务内部错误"})
    def authenticated(self):
        token=self.app.token;auth=self.headers.get("Authorization","")
        if not token or not auth.startswith("Bearer "):return False
        if not hmac.compare_digest(auth[7:].encode(),token.encode()):return False
        origin=self.headers.get("Origin")
        if origin and origin not in ("http://"+self.headers.get("Host",""),"https://"+self.headers.get("Host","")):return False
        return True
    def do_POST(self):
        if not self.authenticated():return self.send_json(401,{"error":"需要管理令牌；仅查看无需登录"})
        try:
            if self.headers.get("Content-Type","").split(";")[0].strip().lower()!="application/json":return self.send_json(415,{"error":"仅接受 JSON"})
            length=int(self.headers.get("Content-Length","0"))
            if length<0 or length>65536:return self.send_json(413,{"error":"请求过大"})
            data=json.loads(self.rfile.read(length)) if length else {}
            if not isinstance(data,dict):raise ValueError("参数应为 JSON 对象")
            path=urlsplit(self.path).path
            if path=="/api/jobs":
                return self.send_json(201,self.app.enrich(self.app.store.create(data)))
            m=re.fullmatch(r"/api/jobs/([a-zA-Z0-9_-]+)/stop",path)
            if m and m[1]!=BASELINE:return self.send_json(200,self.app.enrich(self.app.store.stop(m[1])))
            if m and m[1]==BASELINE:return self.send_json(409,{"error":"原有24小时测试保留，不通过新版界面中断"})
            raise NotFound()
        except NotFound:return self.send_json(404,{"error":"未找到测试任务"})
        except (ValueError,KeyError,TypeError) as e:
            # Validation messages are produced by JobStore, not user-provided config content.
            return self.send_json(400,{"error":str(e)[:240]})
        except Exception:return self.send_json(500,{"error":"无法保存任务，请检查服务状态"})
def make_server(host,port,root,token=None):
    httpd=ThreadingHTTPServer((host,port),Handler);httpd.app=Dashboard(root,token);httpd.daemon_threads=True
    return httpd
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--state",default=os.getenv("NODE_MONITOR_STATE","~/.local/share/independent-node-monitor"))
    p.add_argument("--host",default=os.getenv("NODE_MONITOR_WEB_HOST","127.0.0.1"))
    p.add_argument("--port",type=int,default=int(os.getenv("NODE_MONITOR_WEB_PORT","18081")))
    p.add_argument("--token-file",default=os.getenv("NODE_MONITOR_WEB_TOKEN_FILE",""))
    a=p.parse_args();root=pathlib.Path(a.state).expanduser()
    token=pathlib.Path(a.token_file).read_text().strip() if a.token_file else None
    if token and len(token)<16:raise SystemExit("Management token must be at least 16 characters")
    with make_server(a.host,a.port,root,token) as server:server.serve_forever()
if __name__=="__main__":main()
