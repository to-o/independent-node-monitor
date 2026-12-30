import concurrent.futures as cf, csv, datetime as dt, hashlib, http.client, json, math, os, pathlib, random, re, socket, sqlite3, ssl, statistics, subprocess, sys, tempfile, threading, time, traceback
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
ROUND_DEADLINE=None
# Leave room for a bounded in-flight probe and cleanup before a slot boundary.
PROBE_WINDOW=30
def has_window(seconds=0):
 return ROUND_DEADLINE is None or time.monotonic()+seconds<ROUND_DEADLINE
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
 if cancelled() or campaign_expired() or not has_window(PROBE_WINDOW):return None
 paced()
 if cancelled() or campaign_expired() or not has_window(PROBE_WINDOW):return None
 host,path={'google':('www.google.com','/generate_204'),'openai':('api.openai.com','/v1/models'),'download':('speed.cloudflare.com','/__down?bytes='+str(SPEED_BYTES))}[site]; start=time.monotonic(); status='network_error'; code=0; size=0; ttfb=None; mbps=None; c=None; connect_ms=None; body_ms=None; body_start=None; error_kind=None
 timed_out=threading.Event();timer=None;active_sock=None
 def expire():
  timed_out.set()
  sock=active_sock or getattr(c,'sock',None)
  if sock is not None:
   try:sock.shutdown(socket.SHUT_RDWR)
   except (OSError,AttributeError):pass
 try:
  if cancelled() or campaign_expired(): raise TimeoutError('campaign deadline, network change or stop request')
  c=http.client.HTTPSConnection('127.0.0.1',node['port'],timeout=8,context=TLS);c.set_tunnel(host,443)
  # Bound slow CONNECT/HTTP headers as well as body reads. TLS/connect also retain socket timeouts.
  timer=threading.Timer(25,expire);timer.daemon=True;timer.start();c.connect();active_sock=getattr(c,'sock',None);connect_ms=round((time.monotonic()-start)*1000,1);c.request('GET',path,headers={'Host':host,'User-Agent':'IndependentNodeMonitor/1.0','Accept-Encoding':'identity','Connection':'close','Cache-Control':'no-cache'});r=c.getresponse();code=r.status;ttfb=round((time.monotonic()-start)*1000,1);body_start=time.monotonic()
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
  if timer:timer.cancel()
  if c:c.close()
 if timed_out.is_set():status='timeout';error_kind='probe_deadline';mbps=None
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
 # Historical legacy-only download selection; all public reports use quality.rank.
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
def atomic_output(path, write, *, csv_output=False):
 # Unique sibling temp files permit an on-demand export while the worker
 # writes its own summary. os.replace never exposes a half-written file.
 fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'-',dir=path.parent)
 try:
  with os.fdopen(fd,'w',encoding='utf-8-sig' if csv_output else 'utf-8',newline='' if csv_output else None) as f:
   write(f)
  os.replace(tmp,path)
 finally:
  pathlib.Path(tmp).unlink(missing_ok=True)

def atomic_json(path,obj):
 atomic_output(path,lambda f:json.dump(obj,f,ensure_ascii=False,indent=2,allow_nan=False))
def csv_safe(value):
 if isinstance(value,str) and value.lstrip().startswith(('=','+','-','@','\t','\r','\n')):return "'"+value
 return value
def budget_spent(c):
 if JOB_CONFIG:return c.execute("SELECT coalesce(sum(weighted),0) FROM samples WHERE site='download'").fetchone()[0]
 return c.execute("SELECT coalesce(sum(weighted),0) FROM samples WHERE site='download' AND stamp>=?",((now_utc()-dt.timedelta(hours=24)).isoformat(timespec='seconds'),)).fetchone()[0]
def safe_note(message):
 # Diagnostic/derived-output failure must not invalidate a measurement.
 try:
  with (ROOT/'monitor-error.log').open('a') as log:log.write(utc()+' '+message+'\n')
 except Exception:pass

def report(c, *, export_samples=False):
 """Derived reports share the Web/API rank rules. SQLite remains authoritative."""
 import quality
 meta=json.loads(CAMPAIGN.read_text()) if CAMPAIGN.exists() else None
 now=now_utc().timestamp()
 if meta and meta.get('state')=='stopped':
  try:now=dt.datetime.fromisoformat(meta['stopped_utc']).timestamp()
  except (KeyError,ValueError,TypeError):now=None
 elapsed=quality.elapsed_slot_count(meta,now)
 ranks=quality.rank(DB,NODES,meta.get('planned_slots') if meta else None,sites=SITES,elapsed_slots=elapsed)
 counts=dict(c.execute('SELECT status,count(*) FROM rounds GROUP BY status'));last=c.execute('SELECT id,start,end,status,note FROM rounds ORDER BY id DESC LIMIT 1').fetchone();spent=budget_spent(c)
 job_id=ROOT.name if JOB_CONFIG else 'baseline'
 template_version=None
 if JOB_CONFIG:
  try:template_version=json.loads((ROOT/'job.json').read_text()).get('template_version')
  except (OSError,ValueError,TypeError,AttributeError):pass
 summary={'generated':utc(),'job_id':job_id,'score_version':quality.SCORE_VERSION,'template_version':template_version,'campaign':meta,'slots':dict(c.execute('SELECT status,count(*) FROM slots GROUP BY status')),'download_slots':dict(c.execute('SELECT status,count(*) FROM download_slots GROUP BY status')),'round_counts':counts,'last_round':last,'nodes':len(NODES),'ranking':ranks}
 if JOB_CONFIG:summary.update(config=JOB_CONFIG,download_budget_scope='campaign',reserved_weighted_mib=round(spent/1048576,2),weighted_limit_mib=DAILY_BUDGET/1048576)
 else:summary.update(daily_reserved_weighted_mib=round(spent/1048576,2),daily_weighted_limit_mib=DAILY_BUDGET/1048576)
 # Each output is replaced atomically; no unsupported rolling 7-day label.
 atomic_json(ROOT/'summary.json',summary)
 if ranks:
  def write_rank(f):
   w=csv.writer(f);w.writerow(('job_id',)+quality.RANK_COLUMNS)
   for row in ranks:w.writerow([csv_safe(v) for v in [job_id]+[row.get(k) for k in quality.RANK_COLUMNS]])
  atomic_output(ROOT/'rank.csv',write_rank,csv_output=True)
  if not JOB_CONFIG and meta and meta.get('deadline_utc_epoch',0)-meta.get('anchor_utc_epoch',0)==86400:
   # Preserve the genuine 24-hour legacy name only, without a second rank calculation.
   atomic_output(ROOT/'rank-24h.csv',write_rank,csv_output=True)
 if export_samples:
  names={n['id']:n['name'] for n in NODES}
  def write_samples(f):
   w=csv.writer(f);cur=c.execute('SELECT * FROM samples ORDER BY round_id,node,site');w.writerow(['node_name']+[x[0] for x in cur.description])
   for row in cur:w.writerow([csv_safe(names.get(row[1],row[1])),*(csv_safe(v) for v in row)])
  atomic_output(ROOT/'samples.csv',write_samples,csv_output=True)

def safe_report(c, *, export_samples=False):
 try:report(c,export_samples=export_samples)
 except Exception as exc:
  safe_note('report '+type(exc).__name__)

def ready(proc):
 for _ in range(50):
  if proc.poll() is not None:raise RuntimeError('sidecar exited')
  try:
   with socket.create_connection(('127.0.0.1',NODES[0]['port']),.2):return
  except OSError:time.sleep(.2)
 raise RuntimeError('sidecar not listening')

def download_selection(c):
 """Cover affordable nodes once, then retest promising nodes across windows.

 Reservations (including interrupted attempts) are durable budget history.
 If website evidence is too sparse, retain impartial least-sampled rotation.
 """
 stats={row[0]:(row[1],row[2]) for row in c.execute("SELECT node,count(*),max(stamp) FROM samples WHERE site='download' GROUP BY node")}
 spent=budget_spent(c);selected=[];limit=JOB_CONFIG['download_nodes_per_round']
 ordered=sorted(NODES,key=lambda n:(*stats.get(n['id'],(0,'')),n['id']))
 def affordable(n):return spent+math.ceil(SPEED_BYTES*n['factor'])<=DAILY_BUDGET
 def add(n):
  nonlocal spent
  selected.append(n);spent+=math.ceil(SPEED_BYTES*n['factor'])
 if not any(affordable(n) for n in ordered):return [],'budget_exhausted'
 # Never prioritize a high-ranked node while an affordable node still has
 # no reservation. The second stage can fill a remainder of a small batch.
 for n in ordered:
  if len(selected)>=limit:return selected,'initial_coverage'
  if n['id'] not in stats and affordable(n):add(n)
 if len(selected)>=limit:return selected,'initial_coverage'
 pool=[n for n in ordered if n not in selected]
 reason='fair_rotation'
 try:
  import quality
  meta=json.loads(CAMPAIGN.read_text()) if CAMPAIGN.exists() else None
  elapsed=quality.elapsed_slot_count(meta,now_utc().timestamp())
  rows=quality.rank(DB,NODES,meta.get('planned_slots') if meta else None,sites=SITES,elapsed_slots=elapsed)
  qualified=[r['id'] for r in rows if (r.get('rounds') or 0)>=3 and r.get('score') is not None]
  if len(qualified)>=min(12,len(NODES)):
   top=set(qualified[:12])
   gap=max(3600,2*JOB_CONFIG['download_interval_minutes']*60)
   cutoff=(now_utc()-dt.timedelta(seconds=gap)).isoformat(timespec='seconds')
   pool=[n for n in pool if n['id'] in top and stats.get(n['id'],(0,''))[1]<=cutoff]
   reason='candidate_retest'
 except Exception as exc:safe_note('download shortlist '+type(exc).__name__)
 for n in pool:
  if len(selected)>=limit:break
  if affordable(n):add(n)
 return selected,reason

def download_candidates(c):
 return download_selection(c)[0]

def run(slot=None,kind='legacy', *, window_end=None):
 global ROUND_DEADLINE
 ROUND_DEADLINE=(time.monotonic()+max(0,window_end-now_utc().timestamp())) if window_end is not None else None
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
  # Local connection evidence is diagnostic only; it never decides the node result.
  if kind in ('sites','legacy'):
   try:
    from diagnostics import collect_local_baseline
    collect_local_baseline(DB,rid,WIFI_INTERFACE,deadline=ROUND_DEADLINE)
   except Exception as exc:safe_note('local baseline '+type(exc).__name__)
  if kind=='download':
   try:
    from network_metrics import collect_endpoints
    args=(ROOT/'core/config.yaml',NODES,WIFI_INTERFACE,DB,rid)
    if ROUND_DEADLINE is None:collect_endpoints(*args)
    else:collect_endpoints(*args,deadline=ROUND_DEADLINE)
   except Exception as exc:safe_note('endpoint metrics '+type(exc).__name__)
   if stopped() or campaign_expired():raise RuntimeError('deadline_or_stopped')
   if ROUND_ABORT.is_set() or wifi_ready()!=initial:raise RuntimeError('wifi_changed')
  candidates,selection_reason=download_selection(c) if kind=='download' else ([],None)
  if kind=='download' and not candidates:
   status='budget_exhausted' if selection_reason=='budget_exhausted' else 'complete'
   note='no affordable node reservation remains' if status=='budget_exhausted' else 'no shortlisted retest due or affordable; endpoint observations retained'
   c.execute("UPDATE rounds SET status=?,end=?,note=? WHERE id=?",(status,utc(),note,rid));c.commit();return rid
  if stopped():raise RuntimeError('stop_requested')
  if ROUND_ABORT.is_set() or wifi_ready()!=initial or campaign_expired():raise RuntimeError('wifi_changed_or_deadline')
  # Expired schedule windows are not artificial network failures.
  if not has_window(PROBE_WINDOW):
   c.execute("UPDATE rounds SET status='complete',end=?,note=? WHERE id=?",(utc(),'sampling window exhausted before HTTP; no synthetic attempts',rid));c.commit();return rid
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
    def both(n):return [row for site in SITES if (row:=probe(n,site)) is not None]
    with cf.ThreadPoolExecutor(max_workers=4) as pool:
     for fut in cf.as_completed([pool.submit(both,n) for n in shuffled]):
      rows=fut.result()
      if rows:save(c,rid,rows)
    # The endpoint-DNS observations do not occupy the website probe's reserved
    # capacity. Sample them only when the remaining window allows it.
    if has_window(8):
     try:
      from diagnostics import collect_node_dns
      collect_node_dns(ROOT/'core/config.yaml',NODES,WIFI_INTERFACE,DB,rid,deadline=ROUND_DEADLINE)
     except Exception as exc:safe_note('node DNS '+type(exc).__name__)
   if kind=='legacy':
    # Preserve original baseline rotation and rolling budget for legacy entry point.
    ranks=ranking(c);today=(now_utc()-dt.timedelta(hours=24)).isoformat(timespec='seconds');seen={x[0] for x in c.execute("SELECT node FROM samples WHERE site='download' AND stamp>=?",(today,))}
    lookup={n['id']:n for n in NODES};limit=8 if rid==1 else 2
    campaign=json.loads(CAMPAIGN.read_text()) if CAMPAIGN.exists() else {}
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
    if limit<=0 or campaign_expired() or cancelled() or not has_window(PROBE_WINDOW+1):break
    if wifi_ready()!=initial:raise RuntimeError('wifi_changed')
    weighted=math.ceil(SPEED_BYTES*n['factor'])
    if spent+weighted>DAILY_BUDGET:continue
    # Reservation is durable before any bytes; crash/invalid round cannot refund it.
    save(c,rid,[(n['id'],'download',utc(),'reserved',0,0,None,0,None,weighted,None,None,None,raw_utc())]);spent+=weighted;limit-=1
    row=probe(n,'download')
    if row is not None:save(c,rid,[row])
   if stopped():raise RuntimeError('stop_requested')
   if ROUND_ABORT.is_set() or wifi_ready()!=initial or campaign_expired():raise RuntimeError('wifi_changed_or_deadline')
   count=c.execute("SELECT count(*) FROM samples WHERE round_id=? AND status!='reserved'",(rid,)).fetchone()[0]
  target=len(NODES)*len(SITES) if kind in ('sites','legacy') else len(candidates)
  if kind=='legacy':count=c.execute("SELECT count(*) FROM samples WHERE round_id=? AND site!='download'",(rid,)).fetchone()[0]
  note=f'{kind}: {count}/{target} measurements'
  if count<target:note+='; partial sampling window or reservation limit'
  if selection_reason:note+='; '+selection_reason
  c.execute("UPDATE rounds SET status='complete',end=?,note=? WHERE id=?",(utc(),note,rid));c.commit();return rid
 except Exception as e:
  c.execute("UPDATE rounds SET status=?,note=?,end=? WHERE id=?",('interrupted' if stopped() else 'invalid',str(e)[:120] if isinstance(e,RuntimeError) else type(e).__name__,utc(),rid));c.commit();raise
 finally:
  watch_done.set()
  if watcher:watcher.join(timeout=7)
  ROUND_ABORT.clear();ROUND_DEADLINE=None
  if proc:
   proc.terminate()
   try:proc.wait(timeout=5)
   except subprocess.TimeoutExpired:proc.kill();proc.wait()
  (ROOT/'running.json').unlink(missing_ok=True)
  c.close()
if __name__=='__main__':
 if '--report' in sys.argv:
  with db() as c:report(c,export_samples=True)
 else:
  try:
   run()
   with db() as c:safe_report(c,export_samples=True)
  except Exception:
   with (ROOT/'monitor-error.log').open('a',encoding='utf-8') as f:f.write(utc()+' '+traceback.format_exc()+'\n')
   raise
