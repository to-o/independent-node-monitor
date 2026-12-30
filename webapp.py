"""Local-only node quality dashboard. This service never runs a proxy or probe."""
from __future__ import annotations
import argparse, csv, datetime as dt, hmac, io, json, math, mimetypes, os, pathlib, re, sqlite3, ssl, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, unquote, parse_qs
from contextlib import closing

CODE = pathlib.Path(__file__).resolve().parent
STATIC = CODE / "web"
BASELINE = "baseline"
ID_RE = re.compile(r"^[a-zA-Z0-9_-]{1,80}$")
SAMPLE_COLUMNS = ("round_id","site","stamp","status","http","ms","connect_ms","ttfb","body_ms","bytes","mbps","weighted","error_kind","raw_utc")
ENDPOINT_COLUMNS = ("round_id","stamp","status","tx","rx","loss_pct","rtt_avg_ms","rtt_jitter_ms")
SLOT_COLUMNS = ("kind","slot","planned_utc","actual_utc","raw_utc","round_id","status")
BASELINE_COLUMNS = ("round_id","stamp","status","signal_pct","rssi_dbm","link_rate_mbps","channel",
                    "gateway_status","gateway_tx","gateway_rx","gateway_loss_pct","gateway_rtt_ms",
                    "gateway_jitter_ms","dns_status","dns_ms","valid_round")
DNS_COLUMNS = ("round_id","stamp","status","dns_ms","attempts","address_count","valid_round")
from quality import RANK_COLUMNS
DEFAULT_CONFIG = {"interval_minutes":10,"download_interval_minutes":10,"duration_hours":24,"download_bytes":1048576,"download_budget_mib":160,"sites":["google","openai"],"legacy_download_rotation":True}
class NotFound(Exception): pass
def json_file(path, default=None):
    try: return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError,json.JSONDecodeError): return default

def iso_epoch(value):
    try:return dt.datetime.fromtimestamp(float(value),dt.timezone.utc).isoformat(timespec="seconds")
    except (TypeError,ValueError,OverflowError):return None

def time_epoch(value):
    try:return dt.datetime.fromisoformat(value).timestamp()
    except (TypeError,ValueError,OverflowError):return None

def next_period(path,table,anchor,deadline,period,now,legacy_step=None):
    """Describe the actual next planned batch, never an ETA for a particular node."""
    if not period or period<=0 or now>=deadline:return {"state":"none"}
    step=legacy_step or period
    current=max(0,math.floor((now-anchor)/step))
    scheduled=lambda i: anchor+i*step<deadline and (not legacy_step or i*step%period==0)
    state={}
    if path.is_file():
        try:
            with closing(open_readonly(path)) as c:
                state=dict(c.execute(f"SELECT slot,status FROM {table} WHERE slot>=?", (current,)))
        except sqlite3.Error:pass
    if now>=anchor and scheduled(current) and state.get(current)=="running":
        return {"state":"running","planned_utc":iso_epoch(anchor+current*step),
                "legacy":bool(legacy_step)}
    if scheduled(current) and current not in state and now>=anchor:
        return {"state":"due","planned_utc":iso_epoch(anchor+current*step)}
    i=current+1 if now>=anchor else 0
    while anchor+i*step<deadline:
        if scheduled(i) and i not in state:
            return {"state":"planned","planned_utc":iso_epoch(anchor+i*step)}
        i+=1
    return {"state":"none"}

def schedule_info(job,root):
    if job.get("status") not in ("running","starting"):return {}
    from jobs import utc
    anchor=time_epoch(job.get("start"));deadline=time_epoch(job.get("end"));now=time_epoch(utc(root))
    cfg=job.get("config",{})
    if anchor is None or deadline is None or now is None:return {}
    p=root/"monitor.sqlite3"
    site=float(cfg.get("interval_minutes",0))*60
    down=float(cfg.get("download_interval_minutes",0))*60
    return {"sites":next_period(p,"slots",anchor,deadline,site,now),
            "download":next_period(p,"slots" if job.get("is_baseline") else "download_slots",
                                   anchor,deadline,down,now,site if job.get("is_baseline") else None)}

def elapsed_for(job,root):
    import quality
    from jobs import utc
    campaign=json_file(root/"campaign.json",{}) or {}
    terminal=job.get("status") in ("stopped","failed","completed")
    stamp=job.get("finished_utc") if terminal else utc(root)
    if terminal and not stamp and job.get("status")=="completed":stamp=job.get("end")
    return quality.elapsed_slot_count(campaign,time_epoch(stamp))

def csv_filename(job_id,kind,now):
    # Only route-validated ID, allowed kind and ISO UTC timestamp. No labels/paths.
    date=re.sub(r"[^0-9]", "", (now or "")[:19])
    return f"node-monitor-{job_id}-{date or 'undated'}-{kind}.csv"

def slot_reason(status):
    return {"missed":"offline_or_delayed","wifi_unavailable":"wifi_unavailable",
            "interrupted":"interrupted","invalid":"invalid","cancelled":"cancelled",
            "budget_exhausted":"budget_exhausted","skipped":"skipped"}.get(status,"")

def sample_reason(sample,slot_status):
    if sample.get("included_in_score"):return ""
    if not sample.get("valid_round"):
        return slot_reason(slot_status) or "invalid_or_superseded_round"
    if sample.get("status") in {"reserved","not_tested","not_attempted","skipped","pending",
                                "budget_exhausted","budget_skipped","running","cancelled",
                                "wifi_unavailable","invalid","interrupted"}:
        return sample["status"]
    return "auxiliary_download" if sample.get("site")=="download" else "unpaired_unselected_or_missing_timings"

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
        status={"complete":"completed","stopped":"stopped"}.get(campaign.get("state"),"running")
        row={"id":BASELINE,"name":"既有24小时测试","status":status,"config":config,
             "slots":counts(self.root/"monitor.sqlite3"),"download_slots":{},
             "planned_slots":planned,"start":start,"end":end,
             "finished_utc":campaign.get("stopped_utc") or campaign.get("completed_utc"),"is_baseline":True}
        row["next_schedule"]=schedule_info(row,self.root)
        row["elapsed_slots"]=elapsed_for(row,self.root)
        return row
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
        job["next_schedule"]=schedule_info(job,p)
        job["elapsed_slots"]=elapsed_for(job,p)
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
        if not active:active=next((r["id"] for r in rows if r["status"]=="starting"),None)
        if not active:active=next((r["id"] for r in rows if r["status"]=="queued"),None)
        if not active and rows:
            def ended(row):
                # Stopped/failed tasks retain the original *planned* end; prefer actual finish.
                for key in ("finished_utc","end","start","created_utc"):
                    if (value:=time_epoch(row.get(key))) is not None:return value
                return 0
            active=max(rows,key=ended)["id"]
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
    def quality_options(self,job):
        return {"sites":job.get("config",{}).get("sites"),"elapsed_slots":job.get("elapsed_slots")}
    def ranking(self,job_id):
        import quality
        job=self.job(job_id);path=self.job_state_path(job_id)/"monitor.sqlite3";nodes=self.job_inventory(job)
        if not path.is_file():return {"job":job,"nodes":[]}
        rows=quality.rank(path,nodes,job.get("planned_slots"),**self.quality_options(job))
        return {"job":job,"nodes":rows}
    def detail(self,job_id,node_id):
        import quality
        if not ID_RE.fullmatch(node_id):raise NotFound()
        job=self.job(job_id);node=next((n for n in self.job_inventory(job) if n["id"]==node_id),None)
        if node is None:raise NotFound()
        p=self.job_state_path(job_id)/"monitor.sqlite3"
        if not p.is_file():return {"node":node,"samples":[],"slots":[],"job":job}
        rows=quality.detail(p,node_id,job.get("planned_slots"),node_meta=node,**self.quality_options(job))
        detail_fields=("samples","slots","endpoint_probes","local_baseline","node_dns")
        metrics={k:v for k,v in rows.items() if k not in detail_fields+("node","job")}
        existing=rows.get("node")
        if isinstance(existing,dict):metrics.update(existing)
        return {"node":{**metrics,**node},**{k:rows.get(k,[]) for k in detail_fields},"job":job}
    def export(self,job_id,kind):
        import quality
        kind={"baseline":"local_baseline","dns":"node_dns"}.get(kind,kind)
        if kind not in ("rank","samples","endpoint","slots","local_baseline","node_dns"):raise NotFound()
        job=self.job(job_id);out=io.StringIO();w=csv.writer(out)
        p=self.job_state_path(job_id)/"monitor.sqlite3"
        version=quality.SCORE_VERSION
        # Explicit allowlists exclude secrets, raw socket endpoints, network profiles and arbitrary notes.
        if kind=="rank":
            columns=RANK_COLUMNS
            w.writerow(("job_id",)+columns)
            for row in self.ranking(job_id)["nodes"]:
                w.writerow([csv_safe(v) for v in [job_id]+[row.get(k) for k in columns]])
        else:
            columns=(("node_id","node_name")+SAMPLE_COLUMNS+
                     ("slot","kind","planned_utc","slot_status","valid_round","included_in_score","excluded_reason")
                     if kind=="samples" else ("node_id","node_name")+ENDPOINT_COLUMNS+("valid_round",)
                     if kind=="endpoint" else BASELINE_COLUMNS if kind=="local_baseline"
                     else ("node_id","node_name")+DNS_COLUMNS if kind=="node_dns"
                     else SLOT_COLUMNS+("excluded_reason",))
            w.writerow(("job_id","score_version")+columns)
            if p.is_file():
                # Use the same admission and deduplication logic as node detail.
                nodes=self.job_inventory(job)
                details=quality.details(p,nodes,job.get("planned_slots"),**self.quality_options(job))
                if kind=="slots":
                    rows=details[0].get("slots",[]) if details else []
                    for sl in rows:
                        w.writerow([csv_safe(v) for v in [job_id,version]+[sl.get(k) for k in SLOT_COLUMNS]+[slot_reason(sl.get("status"))]])
                elif kind=="local_baseline":
                    for row in details[0].get("local_baseline",[]) if details else []:
                        w.writerow([csv_safe(v) for v in [job_id,version]+[row.get(k) for k in BASELINE_COLUMNS]])
                else:
                    for detail in details:
                        prefix=[job_id,detail.get("score_version",version),detail.get("id"),detail.get("name")]
                        slots={sl["round_id"]:sl for sl in detail.get("slots",[]) if sl.get("round_id") is not None}
                        for row in detail.get("samples" if kind=="samples" else "node_dns" if kind=="node_dns" else "endpoint_probes",[]):
                            sl=slots.get(row["round_id"],{})
                            values=([row.get(k) for k in SAMPLE_COLUMNS]+[row.get("slot"),row.get("kind"),sl.get("planned_utc"),sl.get("status"),row.get("valid_round"),row.get("included_in_score"),sample_reason(row,sl.get("status"))]
                                    if kind=="samples" else [row.get(k) for k in DNS_COLUMNS] if kind=="node_dns" else [row.get(k) for k in ENDPOINT_COLUMNS]+[row.get("valid_round")])
                            w.writerow([csv_safe(v) for v in prefix+values])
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
            if m:
                from jobs import utc
                kind=parse_qs(url.query).get("kind",["rank"])[0]
                data=self.app.export(m[1],kind)
                filename=csv_filename(m[1],kind,utc(self.app.root))
                return self.send_bytes(200,data,"text/csv; charset=utf-8",{"Content-Disposition":f'attachment; filename="{filename}"'})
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
def make_server(host,port,root,token=None,tls_cert=None,tls_key=None):
    if bool(tls_cert)!=bool(tls_key):raise ValueError("TLS certificate and key must be configured together")
    ctx=None
    if tls_cert:
        ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version=ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(tls_cert,tls_key)
    httpd=ThreadingHTTPServer((host,port),Handler);httpd.app=Dashboard(root,token);httpd.daemon_threads=True
    if ctx:httpd.socket=ctx.wrap_socket(httpd.socket,server_side=True)
    return httpd
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--state",default=os.getenv("NODE_MONITOR_STATE","~/.local/share/independent-node-monitor"))
    p.add_argument("--host",default=os.getenv("NODE_MONITOR_WEB_HOST","127.0.0.1"))
    p.add_argument("--port",type=int,default=int(os.getenv("NODE_MONITOR_WEB_PORT","18081")))
    p.add_argument("--token-file",default=os.getenv("NODE_MONITOR_WEB_TOKEN_FILE",""))
    p.add_argument("--tls-cert",default=os.getenv("NODE_MONITOR_TLS_CERT",""))
    p.add_argument("--tls-key",default=os.getenv("NODE_MONITOR_TLS_KEY",""))
    a=p.parse_args();root=pathlib.Path(a.state).expanduser()
    if bool(a.tls_cert)!=bool(a.tls_key):p.error("TLS certificate and key must be configured together")
    token=pathlib.Path(a.token_file).read_text().strip() if a.token_file else None
    if token and len(token)<16:raise SystemExit("Management token must be at least 16 characters")
    with make_server(a.host,a.port,root,token,a.tls_cert,a.tls_key) as server:server.serve_forever()
if __name__=="__main__":main()
