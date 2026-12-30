"""Optional direct endpoint ICMP observations; never proxy-path packet loss.
DNS and ICMP are bound to the selected Wi-Fi, and protected by the worker's
systemd interface restriction. No endpoint names/IPs are stored or returned.
"""
from __future__ import annotations
from contextlib import closing
import concurrent.futures as cf, datetime as dt, ipaddress, os, pathlib, re, socket, sqlite3, struct, subprocess, sys, time
import quality
def bind_wifi(sock, interface):
    if not interface or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,15}",interface):
        raise ValueError("invalid interface")
    sock.setsockopt(socket.SOL_SOCKET,socket.SO_BINDTODEVICE,interface.encode()+b"\0")
def dns_servers(interface):
    try:
        raw=subprocess.check_output(["nmcli","-g","IP4.DNS","device","show",interface],text=True,timeout=3)
        return list(dict.fromkeys(str(ipaddress.IPv4Address(x)) for x in re.findall(r"\b\d{1,3}(?:\.\d{1,3}){3}\b",raw)))[:2]
    except Exception:return []
def _encode_name(host):
    labels=host.rstrip(".").encode("idna").split(b".")
    if not labels or any(not a or len(a)>63 or not re.fullmatch(rb"[A-Za-z0-9_-]+",a) for a in labels):raise ValueError("invalid DNS name")
    wire=b"".join(bytes([len(a)])+a for a in labels)+b"\0"
    if len(wire)>255:raise ValueError("invalid DNS name")
    return wire
def _skip_name(data,i):
    steps=0
    while i<len(data) and steps<128:
        n=data[i];steps+=1
        if n==0:return i+1
        if n&0xc0==0xc0:
            if i+1>=len(data):raise ValueError("truncated pointer")
            return i+2
        if n>63 or i+1+n>len(data):raise ValueError("invalid DNS label")
        i+=1+n
    raise ValueError("truncated DNS label")
def parse_a_response(data,qid):
    if len(data)<12:raise ValueError("short DNS response")
    ident,flags,qd,an,ns,ar=struct.unpack_from("!6H",data)
    if ident!=qid or not flags&0x8000 or flags&0x0200 or flags&0xf or qd!=1:raise ValueError("unexpected DNS response")
    i=_skip_name(data,12)+4
    ips=[]
    for _ in range(min(an,256)):
        i=_skip_name(data,i)
        if i+10>len(data):raise ValueError("short DNS record")
        kind,klass,ttl,n=struct.unpack_from("!HHIH",data,i);i+=10
        if i+n>len(data):raise ValueError("short DNS data")
        if kind==1 and klass==1 and n==4:ips.append(str(ipaddress.IPv4Address(data[i:i+4])))
        i+=n
    return ips
def resolve_ipv4_observation(host,interface,servers,deadline=None):
    """Measure Wi-Fi resolver time, not DNS inside a remote proxy.
    Internal ip is used only for bound ICMP, never exported or persisted.
    """
    start=time.monotonic();attempts=0
    def out(status,ips=()):
        return {"status":status,"dns_ms":round((time.monotonic()-start)*1000,1) if attempts else None,
                "attempts":attempts,"address_count":len(ips),"ip":ips[0] if ips else None}
    if deadline is not None and time.monotonic()>=deadline:return out("not_sampled")
    if not isinstance(host,str) or not host:return out("unsupported")
    try:addr=ipaddress.ip_address(host)
    except ValueError:addr=None
    if addr is not None:
        return out("literal_ip",[str(addr)]) if addr.version==4 else out("unsupported")
    try:wire=_encode_name(host)
    except (ValueError,UnicodeError):return out("unsupported")
    if not servers:return out("unsupported")
    for server in servers:
        remaining=(deadline-time.monotonic()) if deadline is not None else 1.0
        if remaining<=.05:return out("not_sampled" if not attempts else "resolve_failed")
        try:
            qid=int.from_bytes(os.urandom(2),"big")
            query=struct.pack("!6H",qid,0x0100,1,0,0,0)+wire+struct.pack("!HH",1,1)
            attempts+=1
            with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
                bind_wifi(s,interface);s.settimeout(min(1.0,remaining));s.connect((str(ipaddress.IPv4Address(server)),53));s.send(query);data=s.recv(4096)
            ips=parse_a_response(data,qid)
            if ips:return out("ok",list(dict.fromkeys(ips)))
        except (OSError,ValueError):continue
    return out("resolve_failed")
def resolve_ipv4(host,interface,servers):
    return resolve_ipv4_observation(host,interface,servers)["ip"]
def node_hosts(config_path,nodes):
    """Private authorized template is read only by worker; no endpoint text escapes."""
    import yaml
    try:
        config=yaml.safe_load(pathlib.Path(config_path).read_text(encoding="utf-8"))
        mapping={p.get("name"):p.get("server") for p in config.get("proxies",[]) if isinstance(p,dict)}
    except Exception:mapping={}
    return [(n["id"],mapping.get(n["id"],mapping.get(n["name"]))) for n in nodes]
def _stamp():
    # Use the task's monotonic clock anchor when running inside the worker.
    live=sys.modules.get('monitor')
    if live and hasattr(live,'utc'):return live.utc()
    try:return dt.datetime.fromtimestamp(__import__("time").time()-float(os.getenv("NODE_MONITOR_CLOCK_OFFSET","0")),dt.timezone.utc).isoformat(timespec="seconds")
    except Exception:return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
def _empty(status):return dict(status=status,tx=None,rx=None,loss_pct=None,rtt_avg_ms=None,rtt_jitter_ms=None)
def collect_endpoints(config_path,nodes,interface,db_path,round_id,deadline=None):
    """Collect direct node-server ICMP statistics through Wi-Fi only.
    The trusted runtime config is read by the worker, never by the Web API.
    Unique servers/IPs are probed once; results map to safe node IDs.
    """
    ordered=node_hosts(config_path,nodes)
    hosts=list(dict.fromkeys(h for _,h in ordered if isinstance(h,str) and h))
    servers=dns_servers(interface)
    with cf.ThreadPoolExecutor(max_workers=12) as pool:
        observed=dict(zip(hosts,pool.map(lambda h:resolve_ipv4_observation(h,interface,servers,deadline),hosts)))
    resolved={h:r["ip"] for h,r in observed.items()}
    ips=list(dict.fromkeys(x for x in resolved.values() if x))
    def measure(ip):
        if deadline is not None and deadline-time.monotonic()<8:return _empty("not_sampled")
        try:return quality.icmp_probe(ip,interface,count=3)
        except Exception:return _empty("error")
    with cf.ThreadPoolExecutor(max_workers=12) as pool:
        measured=dict(zip(ips,pool.map(measure,ips)))
    values=[]
    for node,host in ordered:
        ip=resolved.get(host)
        r=measured.get(ip) if ip else _empty(observed.get(host,{}).get("status","unsupported"))
        if not isinstance(r,dict):r=_empty("error")
        values.append((round_id,node,_stamp(),r.get("status","error"),r.get("tx"),r.get("rx"),r.get("loss_pct"),r.get("rtt_avg_ms"),r.get("rtt_jitter_ms")))
    with closing(sqlite3.connect(db_path,timeout=30)) as c:
        c.execute("CREATE TABLE IF NOT EXISTS endpoint_probes(round_id INTEGER,node TEXT,stamp TEXT,status TEXT,tx INTEGER,rx INTEGER,loss_pct REAL,rtt_avg_ms REAL,rtt_jitter_ms REAL,PRIMARY KEY(round_id,node))")
        c.executemany("INSERT OR REPLACE INTO endpoint_probes VALUES(?,?,?,?,?,?,?,?,?)",values)
        c.commit()
    return len(values)
