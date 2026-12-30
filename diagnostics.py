"""Low-cost local/Wi-Fi and node entrance DNS observations.
These diagnostics are not proxy business scores. They never store endpoint
addresses, names, SSID, BSSID, secrets or response bodies.
"""
from __future__ import annotations
from contextlib import closing
import concurrent.futures as cf
import json, pathlib, re, sqlite3, subprocess, time, shutil
import network_metrics as nm
import quality

LOCAL_COLUMNS=("round_id","stamp","status","signal_pct","rssi_dbm","link_rate_mbps","channel","gateway_status","gateway_tx","gateway_rx","gateway_loss_pct","gateway_rtt_ms","gateway_jitter_ms","dns_status","dns_ms")
DNS_COLUMNS=("round_id","node","stamp","status","dns_ms","attempts","address_count")
def _remaining(deadline,default=3):
    return default if deadline is None else max(0.0,min(default,deadline-time.monotonic()))
def _gateway(interface,deadline):
    if _remaining(deadline)<=.05:return None
    try:
        rows=json.loads(subprocess.check_output(["ip","-j","-4","route","get","1.1.1.1","oif",interface],text=True,timeout=_remaining(deadline)))
        row=rows[0]
        if row.get("dev")==interface and row.get("prefsrc"):return row.get("gateway")
    except Exception:pass
    return None
def radio_snapshot(interface,deadline=None):
    result=dict(signal_pct=None,rssi_dbm=None,link_rate_mbps=None,channel=None)
    try:
        for line in pathlib.Path("/proc/net/wireless").read_text().splitlines():
            if line.split(":",1)[0].strip()!=interface:continue
            parts=line.split(":",1)[1].split()
            if len(parts)>=3:
                dbm=float(parts[2].rstrip("."))
                if -120<=dbm<0:result["rssi_dbm"]=dbm
    except (OSError,ValueError):pass
    if _remaining(deadline)<=.05:return result
    try:
        # Do not request a rescan or read SSID/BSSID. This is cached link information.
        raw=subprocess.check_output(["nmcli","-t","-e","no","-f","IN-USE,SIGNAL,RATE,CHAN","device","wifi","list","ifname",interface,"--rescan","no"],text=True,timeout=_remaining(deadline))
        row=next((x for x in raw.splitlines() if x.startswith("*:")),None)
        if row:
            _,signal,rate,channel=row.split(":",3)
            if signal.isdigit() and 0<=int(signal)<=100:result["signal_pct"]=int(signal)
            if channel.isdigit():result["channel"]=int(channel)
    except Exception:pass
    # The AP scan RATE is an advertisement, not negotiated link throughput.
    if shutil.which("iw") and _remaining(deadline)>.05:
        try:
            txt=subprocess.check_output(["iw","dev",interface,"link"],text=True,timeout=_remaining(deadline))
            m=re.search(r"tx bitrate:\s*(\d+(?:\.\d+)?)\s*MBit/s",txt)
            if m:result["link_rate_mbps"]=float(m.group(1))
        except Exception:pass
    return result
def collect_local_baseline(db_path,round_id,interface,deadline=None):
    """One observation per website round; ping and DNS only through Wi-Fi."""
    state=radio_snapshot(interface,deadline)
    gateway=_gateway(interface,deadline)
    try:up=(pathlib.Path("/sys/class/net")/interface/"operstate").read_text().strip()=="up"
    except OSError:up=False
    status="ok" if up and gateway else "network_unavailable"
    servers=nm.dns_servers(interface) if _remaining(deadline)>.05 and up else []
    def ping():
        if not gateway:return {"status":"unsupported"}
        if deadline is not None and deadline-time.monotonic()<8:return {"status":"not_sampled"}
        try:return quality.icmp_probe(gateway,interface,count=3)
        except Exception:return {"status":"error"}
    def dns():
        if not up:return {"status":"network_unavailable"}
        if deadline is not None and _remaining(deadline)<=.05:return {"status":"not_sampled"}
        return nm.resolve_ipv4_observation("example.com",interface,servers,deadline)
    with cf.ThreadPoolExecutor(max_workers=2) as pool:
        a=pool.submit(ping);b=pool.submit(dns);g,d=a.result(),b.result()
    values=(round_id,nm._stamp(),status,state["signal_pct"],state["rssi_dbm"],state["link_rate_mbps"],state["channel"],
            g.get("status"),g.get("tx"),g.get("rx"),g.get("loss_pct"),g.get("rtt_avg_ms"),g.get("rtt_jitter_ms"),d.get("status"),d.get("dns_ms"))
    with closing(sqlite3.connect(db_path,timeout=10)) as c:
        c.execute("""CREATE TABLE IF NOT EXISTS local_baseline(round_id INTEGER PRIMARY KEY,stamp TEXT,status TEXT,signal_pct REAL,rssi_dbm REAL,link_rate_mbps REAL,channel INTEGER,gateway_status TEXT,gateway_tx INTEGER,gateway_rx INTEGER,gateway_loss_pct REAL,gateway_rtt_ms REAL,gateway_jitter_ms REAL,dns_status TEXT,dns_ms REAL)""")
        c.execute("INSERT OR REPLACE INTO local_baseline VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",values);c.commit()
    return dict(zip(LOCAL_COLUMNS,values))
def collect_node_dns(config_path,nodes,interface,db_path,round_id,deadline=None):
    """Deduplicated node entrance DNS: no actual address values are persisted."""
    ordered=nm.node_hosts(config_path,nodes)
    hosts=list(dict.fromkeys(h for _,h in ordered if isinstance(h,str) and h))
    servers=nm.dns_servers(interface) if _remaining(deadline)>.05 else []
    with cf.ThreadPoolExecutor(max_workers=12) as pool:
        results=dict(zip(hosts,pool.map(lambda h:nm.resolve_ipv4_observation(h,interface,servers,deadline),hosts)))
    stamp=nm._stamp();rows=[]
    for node,host in ordered:
        r=results.get(host,{"status":"unsupported","attempts":0})
        rows.append((round_id,node,stamp,r.get("status"),r.get("dns_ms"),r.get("attempts"),r.get("address_count")))
    with closing(sqlite3.connect(db_path,timeout=10)) as c:
        c.execute("""CREATE TABLE IF NOT EXISTS node_dns(round_id INTEGER,node TEXT,stamp TEXT,status TEXT,dns_ms REAL,attempts INTEGER,address_count INTEGER,PRIMARY KEY(round_id,node))""")
        c.executemany("INSERT OR REPLACE INTO node_dns VALUES(?,?,?,?,?,?,?)",rows);c.commit()
    return len(rows)
