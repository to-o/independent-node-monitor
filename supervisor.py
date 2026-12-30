import monitor as m, datetime as dt, json, os, pathlib, time, traceback, contextlib
def iso(t): return dt.datetime.fromtimestamp(t,dt.timezone.utc).isoformat(timespec='seconds')
if not m.CAMPAIGN.exists():
 raw=time.time();bt=m.boottime()
 m.atomic_json(m.CAMPAIGN,{'anchor_utc_epoch':raw-m.CLOCK_OFFSET,'anchor_boottime':bt,'raw_anchor_epoch':raw,'offset_seconds':m.CLOCK_OFFSET,'offset_uncertainty_seconds':float(os.environ.get('NODE_MONITOR_CLOCK_UNCERTAINTY','0')),'boot_id':m.BOOT_ID,'deadline_utc_epoch':raw-m.CLOCK_OFFSET+86400,'interval_seconds':600,'planned_slots':144,'wifi_profile':m.WIFI_PROFILE,'interface':m.WIFI_INTERFACE,'state':'running'})
meta=json.loads(m.CAMPAIGN.read_text())
if meta.get('state')=='complete': raise SystemExit(0)
def fill_slot(c,slot,status,note=None,network=None,rid=None):
 c.execute('INSERT OR REPLACE INTO slots VALUES(?,?,?,?,?,?,?,?,?)',(slot,iso(meta['anchor_utc_epoch']+slot*600),m.utc(),m.raw_utc(),m.BOOT_ID,json.dumps(network),status,rid,note));c.commit()
while True:
 now=m.now_utc().timestamp(); slot=int((now-meta['anchor_utc_epoch'])//600)
 with contextlib.closing(m.db()) as c:
  for missed in range(min(max(slot,0),144)):
   if not c.execute('SELECT 1 FROM slots WHERE slot=?',(missed,)).fetchone():fill_slot(c,missed,'missed','device offline, restart or prior run delayed')
  if slot>=144 or now>=meta['deadline_utc_epoch']:
   c.execute("UPDATE slots SET status='interrupted',note='not completed before deadline' WHERE status='running'");c.commit()
   meta['state']='complete';meta['completed_utc']=m.utc();m.atomic_json(m.CAMPAIGN,meta);m.report(c);break
  if slot<0:
   time.sleep(2);continue
  entry=c.execute('SELECT status FROM slots WHERE slot=?',(slot,)).fetchone()
  if entry and entry[0]=='running':fill_slot(c,slot,'interrupted','previous process stopped')
  elif not entry:
   wifi=m.wifi_ready()
   if not wifi:
    fill_slot(c,slot,'wifi_unavailable','configured Wi-Fi not ready; no network requests');m.report(c)
   else:
    fill_slot(c,slot,'running',network=wifi)
    try:
     rid=m.run(slot);fill_slot(c,slot,'complete',network=wifi,rid=rid)
    except Exception as e:
     r=c.execute('SELECT id FROM rounds WHERE slot=? ORDER BY id DESC LIMIT 1',(slot,)).fetchone()
     fill_slot(c,slot,'invalid',type(e).__name__,network=wifi,rid=r[0] if r else None)
     with (m.ROOT/'monitor-error.log').open('a') as f:f.write(m.utc()+' '+traceback.format_exc()+'\n')
    m.report(c)
 next_utc=meta['anchor_utc_epoch']+(slot+1)*600
 while m.now_utc().timestamp()<next_utc:
  time.sleep(min(15,max(.1,next_utc-m.now_utc().timestamp())))
