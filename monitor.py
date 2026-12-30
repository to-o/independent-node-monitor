import concurrent.futures as cf, csv, datetime as dt, hashlib, http.client, json, math, os, pathlib, random, re, socket, sqlite3, ssl, statistics, subprocess, sys, threading, time, traceback
ROOT=pathlib.Path(os.environ.get('NODE_MONITOR_STATE',pathlib.Path(__file__).resolve().parent)).expanduser().resolve()
WIFI_INTERFACE=os.environ.get('NODE_MONITOR_INTERFACE','wlo1')
WIFI_PROFILE=os.environ.get('NODE_MONITOR_WIFI_PROFILE','')
CLOCK_OFFSET=float(os.environ.get('NODE_MONITOR_CLOCK_OFFSET','0'))
NODES=json.loads((ROOT/'nodes.json').read_text(encoding='utf-8'))
DB=ROOT/'monitor.sqlite3'; TLS=ssl.create_default_context(); CORE=ROOT/'bin/mihomo'
JOB_CONFIG=json.loads((ROOT/'config.json').read_text()) if (ROOT/'.prepared.json').exists() else None
SPEED_BYTES=JOB_CONFIG['download_bytes'] if JOB_CONFIG else 1048576
DAILY_BUDGET=(JOB_CONFIG['download_budget_mib'] if JOB_CONFIG else 160)*1048576
SITES=tuple(JOB_CONFIG['sites']) if JOB_CONFIG else ('google','openai')
creating=0x08000000 if os.name=='nt' else 0
THROTTLE=threading.Lock(); NEXT=0.0
STOP_EVENT=threading.Event()
ROUND_ABORT=threading.Event()
def stopped(): return STOP_EVENT.is_set()
def cancelled(): return stopped() or ROUND_ABORT.is_set()

CAMPAIGN=ROOT/'campaign.json'
BOOT_ID=pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()
def boottime(): return time.clock_gettime(time.CLOCK_BOOTTIME)
def now_utc():
 if CAMPAIGN.exists():
  m=json.loads(CAMPAIGN.read_text())
  stamp=m['anchor_utc_epoch']+(boottime()-m['anchor_boottime']) if m['boot_id']==BOOT_ID else time.time()-m['offset_seconds']
  return dt.datetime.fromtimestamp(stamp,dt.timezone.utc)
 return dt.datetime.fromtimestamp(time.time()-CLOCK_OFFSET,dt.timezone.utc)
def utc(): return now_utc().isoformat(timespec='seconds')
def raw_utc(): return dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')
def wifi_ready():
 try:
  profile=subprocess.check_output(['nmcli','-g','GENERAL.CONNECTION','device','show',WIFI_INTERFACE],text=True,timeout=3).strip()
  if not profile or profile=='--' or (WIFI_PROFILE and profile!=WIFI_PROFILE): return None
  if (pathlib.Path('/sys/class/net')/WIFI_INTERFACE/'operstate').read_text().strip()!='up': return None
  route=json.loads(subprocess.check_output(['ip','-j','-4','route','get','1.1.1.1','oif',WIFI_INTERFACE],text=True,timeout=3))[0]
  if route.get('dev')!=WIFI_INTERFACE or not route.get('prefsrc'): return None
  return {'profile':profile,'device':WIFI_INTERFACE,'source':route['prefsrc'],'gateway':route.get('gateway')}
 except Exception:return None
def campaign_expired():
 if not CAMPAIGN.exists(): return False
 return now_utc().timestamp()>=json.loads(CAMPAIGN.read_text())['deadline_utc_epoch']
def db():
 c=sqlite3.connect(DB,timeout=30);c.execute('PRAGMA journal_mode=WAL');c.executescript('''CREATE TABLE IF NOT EXISTS rounds(id INTEGER PRIMARY KEY,start TEXT,end TEXT,status TEXT,note TEXT); CREATE TABLE IF NOT EXISTS samples(round_id INTEGER,node TEXT,site TEXT,stamp TEXT,status TEXT,http INTEGER,ms REAL,ttfb REAL,bytes INTEGER,mbps REAL,weighted INTEGER,PRIMARY KEY(round_id,node,site)); CREATE INDEX IF NOT EXISTS sample_stamp ON samples(stamp); CREATE INDEX IF NOT EXISTS sample_node ON samples(node,stamp); CREATE TABLE IF NOT EXISTS slots(slot INTEGER PRIMARY KEY,planned_utc TEXT,actual_utc TEXT,raw_utc TEXT,boot_id TEXT,network TEXT,status TEXT,round_id INTEGER,note TEXT); CREATE TABLE IF NOT EXISTS download_slots(slot INTEGER PRIMARY KEY,planned_utc TEXT,actual_utc TEXT,raw_utc TEXT,boot_id TEXT,network TEXT,status TEXT,round_id INTEGER,note TEXT);''')
 for tab,cols in [('samples',[('connect_ms','REAL'),('body_ms','REAL'),('error_kind','TEXT'),('raw_utc','TEXT')]),('rounds',[('slot','INTEGER'),('raw_utc','TEXT'),('network','TEXT'),('kind',"TEXT DEFAULT 'legacy'")])]:
  existing={x[1] for x in c.execute('PRAGMA table_info('+tab+')')}
  for name,kind in cols:
   if name not in existing:c.execute('ALTER TABLE '+tab+' ADD COLUMN '+name+' '+kind)
 c.commit();return c

def paced():
 global NEXT
 with THROTTLE:
  now=time.monotonic(); STOP_EVENT.wait(max(0,NEXT-now)); NEXT=time.monotonic()+0.5

def read_capped(response, cap, deadline):
 data=bytearray()
 reader=getattr(response,'read1',response.read)
 while len(data)<cap:
  if cancelled() or campaign_expired() or time.monotonic()>=deadline:raise TimeoutError()
  chunk=reader(min(65536,cap-len(data)))
  if not chunk:break
  data.extend(chunk)
 return bytes(data)
def probe(node,site):
 paced();host,path={'google':('www.google.com','/generate_204'),'openai':('api.openai.com','/v1/models'),'download':('speed.cloudflare.com','/__down?bytes='+str(SPEED_BYTES))}[site]; start=time.monotonic(); status='network_error'; code=0; size=0; ttfb=None; mbps=None; c=None; connect_ms=None; body_ms=None; body_start=None; error_kind=None
 try:
  if cancelled() or campaign_expired(): raise TimeoutError('campaign deadline, network change or stop request')
  c=http.client.HTTPSConnection('127.0.0.1',node['port'],timeout=8,context=TLS);c.set_tunnel(host,443);c.connect();connect_ms=round((time.monotonic()-start)*1000,1);c.request('GET',path,headers={'Host':host,'User-Agent':'IndependentNodeMonitor/1.0','Accept-Encoding':'identity','Connection':'close','Cache-Control':'no-cache'});r=c.getresponse();code=r.status;ttfb=round((time.monotonic()-start)*1000,1);body_start=time.monotonic()
  if site=='download':
   if code!=200: status='http_'+str(code)
   elif r.getheader('Content-Encoding','identity').lower() not in ('identity',''): status='encoded_body'
   else:
    begin=time.monotonic();deadline=start+25
    # The legacy baseline retains its exact-length sentinel check. A queued job
    # never reads more than its configured payload, even with chunked responses.
    limit=SPEED_BYTES if JOB_CONFIG else SPEED_BYTES+1
    length=r.getheader('Content-Length')
    if JOB_CONFIG and length is not None and length!=str(SPEED_BYTES):
     status='wrong_length'
    else:
     while size<limit:
      if cancelled() or campaign_expired() or time.monotonic()>deadline: raise TimeoutError()
      chunk=getattr(r,'read1',r.read)(min(65536,limit-size))
      if not chunk:break
      size+=len(chunk)
     if size==SPEED_BYTES:status='ok';mbps=round(size*8/max(time.monotonic()-begin,0.001)/1e6,3)
     else:status='wrong_length'
  elif site=='google':
   body=read_capped(r,65537,start+25);size=len(body);status='ok' if code==204 and not body and not r.getheader('Location') else 'http_'+str(code)
  else:
   body=read_capped(r,65537,start+25);size=len(body)
   try: msg=str(json.loads(body).get('error',{}).get('message','')).lower()
   except Exception:msg=''
   if code==401 and any(k in msg for k in ('authentication','api key','bearer','authorization')):status='ok'
   elif code==429:status='rate_limited'
   elif code==403:status='forbidden_or_region'
   else:status='http_'+str(code)
 except (TimeoutError,socket.timeout) as e:status='timeout';error_kind=type(e).__name__
 except ssl.SSLError as e:status='tls_error';error_kind=str(getattr(e,'reason',None) or type(e).__name__)
 except (OSError,http.client.HTTPException) as e:status='network_error';error_kind=type(e).__name__+':'+str(getattr(e,'winerror',None) or getattr(e,'errno',None) or '')
 finally:
  if c:c.close()
 elapsed=round((time.monotonic()-start)*1000,1);body_ms=round((time.monotonic()-body_start)*1000,1) if body_start else None;return (node['id'],site,utc(),status,code,elapsed,ttfb,size,mbps,math.ceil(SPEED_BYTES*node['factor']) if site=='download' else 0,connect_ms,body_ms,error_kind,raw_utc())

def save(c,rid,rows):
 c.executemany('INSERT OR REPLACE INTO samples(round_id,node,site,stamp,status,http,ms,ttfb,bytes,mbps,weighted,connect_ms,body_ms,error_kind,raw_utc) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',[(rid,*r) for r in rows]);c.commit()

def percentile(a,q):
 if not a:return None
 a=sorted(a);return round(a[min(len(a)-1,math.ceil(q*len(a))-1)],1)
def wilson(k,n):
 if not n:return 0
 p=k/n;z=1.96;return (p+z*z/(2*n)-z*math.sqrt((p*(1-p)+z*z/(4*n))/n))/(1+z*z/n)
def ranking(c,hours=24):
 cutoff=(now_utc()-dt.timedelta(hours=hours)).isoformat(timespec='seconds');results=[]
 meta=json.loads(CAMPAIGN.read_text()) if CAMPAIGN.exists() else None
 if meta:cutoff=dt.datetime.fromtimestamp(meta['anchor_utc_epoch'],dt.timezone.utc).isoformat(timespec='seconds')
 expected=c.execute('SELECT count(*) FROM slots').fetchone()[0] if meta else None
 planned=meta.get('planned_slots') if meta else None
 # Job reports only count finished valid rounds. Legacy mode also ranks its
 # in-progress site measurements to prioritize the original download logic.
 round_states="'complete'" if JOB_CONFIG else "'complete','running'"
 for n in NODES:
  rows=c.execute(f'SELECT s.round_id,s.site,s.status,s.ms,s.mbps,s.stamp,r.slot FROM samples s JOIN rounds r ON r.id=s.round_id WHERE s.node=? AND s.stamp>=? AND r.status IN ({round_states}) ORDER BY s.round_id',(n['id'],cutoff)).fetchall(); rounds={}; sp=[];gg=[];oo=[];times=[];download_attempts=0
  for rid,site,status,ms,mbps,stamp,slot in rows:
   if site=='download':
    if status!='reserved':download_attempts+=1
    if status=='ok' and mbps is not None:sp.append(mbps)
   elif site in SITES:
    rounds.setdefault((slot if slot is not None else rid,rid),{})[site]=status;times.append(stamp)
    if status=='ok':(gg if site=='google' else oo).append(ms)
  pairs=[(key,r) for key,r in sorted(rounds.items()) if all(site in r for site in SITES)]
  total=len(pairs);both=sum(all(r[site]=='ok' for site in SITES) for _,r in pairs);g=sum(r.get('google')=='ok' for _,r in pairs);o=sum(r.get('openai')=='ok' for _,r in pairs);streak=worst=0;previous=None
  for (slot,_),r in pairs:
   if previous is not None and slot!=previous+1:streak=0
   streak=0 if all(r[site]=='ok' for site in SITES) else streak+1;worst=max(worst,streak);previous=slot
  if expected and previous is not None and previous!=expected-1:streak=0
  span=(dt.datetime.fromisoformat(max(times))-dt.datetime.fromisoformat(min(times))).total_seconds()/3600 if times else 0
  coverage=round(100*total/expected,2) if expected else None
  results.append({'node':n['name'],'id':n['id'],'factor':n['factor'],'rounds':total,'both_ok':both,'both_pct':round(100*both/total,2) if total else None,'google_pct':round(100*g/total,2) if total and 'google' in SITES else None,'openai_pct':round(100*o/total,2) if total and 'openai' in SITES else None,'wilson':round(wilson(both,total),4),'google_p50_ms':percentile(gg,.5),'google_p95_ms':percentile(gg,.95),'openai_p50_ms':percentile(oo,.5),'openai_p95_ms':percentile(oo,.95),'max_failure_streak':worst,'latest_failure_streak':streak,'download_samples':len(sp),'download_attempts':download_attempts,'download_mbps_median':round(statistics.median(sp),2) if sp else None,'sample_hours':round(span,2),'expected_rounds':expected,'planned_rounds':planned,'coverage_pct':coverage,'provisional':total<20 or span<12 or (coverage is not None and coverage<90)})
 return sorted(results,key=lambda x:(-x['wilson'],x['max_failure_streak'],x['latest_failure_streak'],sum((x[s+'_p95_ms'] or 99999) for s in SITES),-(x['download_mbps_median'] or 0),x['factor']))
def atomic_json(path,obj):
 temp=path.with_suffix('.tmp');temp.write_text(json.dumps(obj,ensure_ascii=False,indent=2),encoding='utf-8');temp.replace(path)
def csv_safe(value):
 if isinstance(value,str) and value.lstrip().startswith(('=','+','-','@','\t','\r','\n')):return "'"+value
 return value
def budget_spent(c):
 if JOB_CONFIG:return c.execute("SELECT coalesce(sum(weighted),0) FROM samples WHERE site='download'").fetchone()[0]
 return c.execute("SELECT coalesce(sum(weighted),0) FROM samples WHERE site='download' AND stamp>=?",((now_utc()-dt.timedelta(hours=24)).isoformat(timespec='seconds'),)).fetchone()[0]
def report(c):
 ranks=ranking(c);long=ranking(c,168) if not JOB_CONFIG else None;counts=dict(c.execute('SELECT status,count(*) FROM rounds GROUP BY status'));last=c.execute('SELECT id,start,end,status,note FROM rounds ORDER BY id DESC LIMIT 1').fetchone();spent=budget_spent(c)
 summary={'generated':utc(),'campaign':json.loads(CAMPAIGN.read_text()) if CAMPAIGN.exists() else None,'slots':dict(c.execute('SELECT status,count(*) FROM slots GROUP BY status')),'download_slots':dict(c.execute('SELECT status,count(*) FROM download_slots GROUP BY status')),'round_counts':counts,'last_round':last,'nodes':len(NODES),'daily_reserved_weighted_mib':round(spent/1048576,2),'daily_weighted_limit_mib':DAILY_BUDGET/1048576,'top24h':ranks[:12],'ranking':ranks}
 if JOB_CONFIG:summary.update(config=JOB_CONFIG,download_budget_scope='campaign',reserved_weighted_mib=round(spent/1048576,2),weighted_limit_mib=DAILY_BUDGET/1048576)
 else:summary['top7d']=long[:12]
 atomic_json(ROOT/'summary.json',summary)
 exports=[('rank-24h.csv',ranks)]
 if long is not None:exports.append(('rank-7d.csv',long))
 for label,table in exports:
  p=ROOT/label;tmp=p.with_suffix('.tmp')
  with tmp.open('w',encoding='utf-8-sig',newline='') as f:w=csv.DictWriter(f,fieldnames=list(table[0]));w.writeheader();w.writerows({k:csv_safe(v) for k,v in row.items()} for row in table)
  tmp.replace(p)
 p=ROOT/'samples.csv';tmp=p.with_suffix('.tmp'); names={n['id']:n['name'] for n in NODES}
 with tmp.open('w',encoding='utf-8-sig',newline='') as f:
  w=csv.writer(f); cur=c.execute('SELECT * FROM samples ORDER BY round_id,node,site'); w.writerow(['node_name']+[x[0] for x in cur.description])
  for row in cur:w.writerow([csv_safe(names.get(row[1],row[1])),*(csv_safe(v) for v in row)])
 tmp.replace(p)
def ready(proc):
 for _ in range(50):
  if proc.poll() is not None:raise RuntimeError('sidecar exited')
  try:
   with socket.create_connection(('127.0.0.1',NODES[0]['port']),.2):return
  except OSError:time.sleep(.2)
 raise RuntimeError('sidecar not listening')

def download_candidates(c):
 """Fair rotation by historical reservations, not success or speed."""
 stats={row[0]:(row[1],row[2]) for row in c.execute("SELECT node,count(*),max(stamp) FROM samples WHERE site='download' GROUP BY node")}
 spent=budget_spent(c);selected=[]
 for n in sorted(NODES,key=lambda n:(*stats.get(n['id'],(0,'')),n['id'])):
  weighted=math.ceil(SPEED_BYTES*n['factor'])
  if spent+weighted>DAILY_BUDGET:continue
  selected.append(n);spent+=weighted
  if len(selected)>=JOB_CONFIG['download_nodes_per_round']:break
 return selected
def run(slot=None,kind='legacy'):
 c=db();c.execute("UPDATE rounds SET status='interrupted',end=? WHERE status='running'",(utc(),));rid=c.execute("INSERT INTO rounds(start,status,slot,raw_utc,network,kind) VALUES(?,'running',?,?,?,?)",(utc(),slot,raw_utc(),json.dumps(wifi_ready()),kind)).lastrowid;c.commit();proc=None;watcher=None;watch_done=threading.Event();ROUND_ABORT.clear()
 try:
  initial=wifi_ready()
  if not initial or stopped():raise RuntimeError('wifi_not_ready_or_stopped')
  if JOB_CONFIG:
   # Detect even a reconnect to the same network when it spans a polling tick.
   # Systemd remains the independent no-Ethernet safety boundary.
   def watch():
    while not watch_done.wait(2):
     if wifi_ready()!=initial:
      ROUND_ABORT.set();return
   watcher=threading.Thread(target=watch,daemon=True);watcher.start()
  if kind=='download':
   try:
    from network_metrics import collect_endpoints
    collect_endpoints(ROOT/'core/config.yaml',NODES,WIFI_INTERFACE,DB,rid)
   except Exception as exc:
    with (ROOT/'monitor-error.log').open('a') as log:log.write(utc()+' endpoint metrics '+type(exc).__name__+'\n')
   if stopped() or campaign_expired():raise RuntimeError('deadline_or_stopped')
   if ROUND_ABORT.is_set() or wifi_ready()!=initial:raise RuntimeError('wifi_changed')
  candidates=download_candidates(c) if kind=='download' else []
  if kind=='download' and not candidates:
   c.execute("UPDATE rounds SET status='budget_exhausted',end=?,note=? WHERE id=?",(utc(),'no affordable node reservation remains',rid));c.commit();report(c);return rid
  # Refuse collisions; never operate another process's sockets. The worker
  # checks all template listeners before entering a task.
  for n in NODES:
   with socket.socket() as s:s.bind(('127.0.0.1',n['port']))
  with socket.socket() as s:s.bind(('127.0.0.1',21999))
  with (ROOT/'core.log').open('ab') as log:
   proc=subprocess.Popen([str(CORE),'-d',str(ROOT/'core'),'-f',str(ROOT/'core/config.yaml')],stdout=log,stderr=log,creationflags=creating);ready(proc)
   atomic_json(ROOT/'running.json',{'pid':os.getpid(),'core_pid':proc.pid,'round':rid,'start':utc()})
   if kind in ('sites','legacy'):
    shuffled=NODES.copy();random.shuffle(shuffled)
    def both(n):return [probe(n,site) for site in SITES]
    with cf.ThreadPoolExecutor(max_workers=4) as pool:
     for fut in cf.as_completed([pool.submit(both,n) for n in shuffled]):save(c,rid,fut.result())
   if kind=='legacy':
    # Preserve original baseline rotation and rolling budget for legacy entry point.
    ranks=ranking(c);today=(now_utc()-dt.timedelta(hours=24)).isoformat(timespec='seconds');seen={x[0] for x in c.execute("SELECT node FROM samples WHERE site='download' AND stamp>=?",(today,))}
    lookup={n['id']:n for n in NODES};limit=8 if rid==1 else 2
    campaign=json.loads(CAMPAIGN.read_text())
    period=int(campaign.get('legacy_download_interval_seconds',campaign.get('interval_seconds',600)))
    if period>0 and slot is not None and (slot*int(campaign.get('interval_seconds',600)))%period!=0:limit=0
    eligible=sorted((r for r in ranks if r['id'] not in seen),key=lambda r:(-r['wilson'],r['factor']))
    if not eligible:
     old=(now_utc()-dt.timedelta(hours=2)).isoformat(timespec='seconds')
     stats={row[0]:(row[1],row[2]) for row in c.execute("SELECT node,count(*),max(stamp) FROM samples WHERE site='download' AND stamp>=? GROUP BY node",(today,))}
     eligible=sorted([r for r in ranks[:12] if stats.get(r['id'],(0,''))[0]<4 and stats.get(r['id'],(0,''))[1]<old],key=lambda r:(stats.get(r['id'],(0,''))[0],stats.get(r['id'],(0,''))[1]))
    candidates=[lookup[r['id']] for r in eligible]
   else:limit=len(candidates)
   spent=budget_spent(c)
   for n in candidates:
    if limit<=0 or campaign_expired() or cancelled():break
    if wifi_ready()!=initial:raise RuntimeError('wifi_changed')
    weighted=math.ceil(SPEED_BYTES*n['factor'])
    if spent+weighted>DAILY_BUDGET:continue
    # Reservation is durable before any bytes; crash/invalid round cannot refund it.
    save(c,rid,[(n['id'],'download',utc(),'reserved',0,0,None,0,None,weighted,None,None,None,raw_utc())]);spent+=weighted;limit-=1
    save(c,rid,[probe(n,'download')])
   if stopped():raise RuntimeError('stop_requested')
   if ROUND_ABORT.is_set() or wifi_ready()!=initial or campaign_expired():raise RuntimeError('wifi_changed_or_deadline')
   c.execute("UPDATE rounds SET status='complete',end=?,note=? WHERE id=?",(utc(),f'{kind}: {len(NODES)} fixed per-node listeners',rid));c.commit();report(c);return rid
 except Exception as e:
  c.execute("UPDATE rounds SET status=?,note=?,end=? WHERE id=?",('interrupted' if stopped() else 'invalid',str(e)[:120] if isinstance(e,RuntimeError) else type(e).__name__,utc(),rid));c.commit();report(c);raise
 finally:
  watch_done.set()
  if watcher:watcher.join(timeout=7)
  ROUND_ABORT.clear()
  if proc:
   proc.terminate()
   try:proc.wait(timeout=5)
   except subprocess.TimeoutExpired:proc.kill();proc.wait()
  (ROOT/'running.json').unlink(missing_ok=True)
  c.close()
if __name__=='__main__':
 if '--report' in sys.argv:
  with db() as c:report(c)
 else:
  try:run()
  except Exception:
   with (ROOT/'monitor-error.log').open('a',encoding='utf-8') as f:f.write(utc()+' '+traceback.format_exc()+'\n')
   raise
