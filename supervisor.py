"""Schedule wall-clock anchored slots; never replay elapsed network samples."""
import contextlib
import datetime as dt
import json
import math
import os
import signal
import time

import monitor as m


def iso(t):
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).isoformat(timespec="seconds")


def make_campaign():
    raw, bt = time.time(), m.boottime()
    cfg = m.JOB_CONFIG
    anchor = raw - m.CLOCK_OFFSET
    duration = (cfg["duration_hours"] if cfg else 24) * 3600
    interval = (cfg["interval_minutes"] if cfg else 10) * 60
    download = cfg["download_interval_minutes"] * 60 if cfg else 0
    return dict(anchor_utc_epoch=anchor, anchor_boottime=bt, raw_anchor_epoch=raw,
                offset_seconds=m.CLOCK_OFFSET,
                offset_uncertainty_seconds=float(os.environ.get("NODE_MONITOR_CLOCK_UNCERTAINTY", "0")),
                boot_id=m.BOOT_ID, deadline_utc_epoch=anchor+duration,
                interval_seconds=interval, planned_slots=math.ceil(duration/interval),
                download_interval_seconds=download,
                planned_download_slots=math.ceil(duration/download) if download else 0,
                wifi_profile=m.WIFI_PROFILE, interface=m.WIFI_INTERFACE, state="running")


def schedules(meta):
    yield "slots", meta["interval_seconds"], meta["planned_slots"], "sites" if m.JOB_CONFIG else "legacy"
    if meta.get("download_interval_seconds", 0) > 0:
        yield "download_slots", meta["download_interval_seconds"], meta["planned_download_slots"], "download"


def record_slot(c, meta, table, interval, slot, status, note=None, network=None, rid=None):
    # Table names are constants from schedules(), never user input.
    stamp = m.utc() if status == "running" else None
    c.execute(f"""INSERT INTO {table}(slot,planned_utc,actual_utc,raw_utc,boot_id,network,status,round_id,note)
         VALUES(?,?,?,?,?,?,?,?,?)
         ON CONFLICT(slot) DO UPDATE SET status=excluded.status, round_id=coalesce(excluded.round_id,{table}.round_id),
         note=excluded.note""",
              (slot, iso(meta["anchor_utc_epoch"]+slot*interval), stamp, m.raw_utc(), m.BOOT_ID,
               json.dumps(network), status, rid, note))
    c.commit()


def next_slot(c, meta, table, interval, planned, now):
    """Fill elapsed gaps once. Never schedule probes for elapsed slots."""
    current = math.floor((now-meta["anchor_utc_epoch"])/interval)
    for slot in range(min(max(current, 0), planned)):
        if not c.execute(f"SELECT 1 FROM {table} WHERE slot=?", (slot,)).fetchone():
            record_slot(c, meta, table, interval, slot, "missed", "device offline, restart or prior round delayed")
    if current < 0 or current >= planned:
        return None
    if c.execute(f"SELECT 1 FROM {table} WHERE slot=?", (current,)).fetchone():
        return None
    return current


def recover_interrupted(c):
    c.execute("UPDATE rounds SET status='interrupted',end=? WHERE status='running'", (m.utc(),))
    for table, kind in (("slots", "sites" if m.JOB_CONFIG else "legacy"), ("download_slots", "download")):
        for (slot,) in c.execute(f"SELECT slot FROM {table} WHERE status='running'").fetchall():
            row=c.execute("SELECT id,status FROM rounds WHERE slot=? AND kind=? ORDER BY id DESC LIMIT 1",(slot,kind)).fetchone()
            # A crash after durable round completion but before slot completion is recoverable.
            status=row[1] if row and row[1] in ("complete","budget_exhausted") else "interrupted"
            c.execute(f"UPDATE {table} SET status=?,round_id=?,note=? WHERE slot=?",
                      (status,row[0] if row else None,"recovered after supervisor restart",slot))
    c.commit()


def execute_slot(c, meta, table, interval, slot, kind):
    wifi = m.wifi_ready()
    if not wifi:
        record_slot(c, meta, table, interval, slot, "wifi_unavailable",
                    "configured Wi-Fi not ready; no network requests")
        return
    if m.stopped() or m.campaign_expired():
        return
    record_slot(c, meta, table, interval, slot, "running", network=wifi)
    try:
        rid = m.run(slot, kind)
        result = c.execute("SELECT status,note FROM rounds WHERE id=?", (rid,)).fetchone()
        status, note = result if result else ("invalid", "round record missing")
        record_slot(c, meta, table, interval, slot, status, note, network=wifi, rid=rid)
    except Exception as e:
        row = c.execute("SELECT id FROM rounds WHERE slot=? AND kind=? ORDER BY id DESC LIMIT 1", (slot,kind)).fetchone()
        record_slot(c, meta, table, interval, slot, "interrupted" if m.stopped() else "invalid",
                    type(e).__name__, network=wifi, rid=row[0] if row else None)
        # Do not log arbitrary exceptions with credentials or paths.
        with (m.ROOT/"monitor-error.log").open("a") as f:
            f.write(m.utc()+" "+type(e).__name__+"\n")


def run():
    if not m.CAMPAIGN.exists():
        m.atomic_json(m.CAMPAIGN, make_campaign())
    meta = json.loads(m.CAMPAIGN.read_text())
    if meta.get("state") == "complete":
        raise SystemExit(0)
    # Freeze the approved network for a campaign across service restarts.
    if m.JOB_CONFIG and (meta.get("interface") != m.WIFI_INTERFACE or meta.get("wifi_profile") != m.WIFI_PROFILE):
        raise RuntimeError("configured campaign Wi-Fi changed")
    with contextlib.closing(m.db()) as c:
        recover_interrupted(c)
        m.report(c)
        while not m.stopped():
            now = m.now_utc().timestamp()
            due = []
            for table, interval, planned, kind in schedules(meta):
                slot = next_slot(c, meta, table, interval, planned, now)
                if slot is not None:
                    due.append((table,interval,slot,kind))
            if now >= meta["deadline_utc_epoch"]:
                meta.update(state="complete",completed_utc=m.utc())
                m.atomic_json(m.CAMPAIGN,meta)
                m.report(c)
                return
            if due:
                # If both cadences are due, run the priority site round once, then
                # recalculate time: an expired download slot is marked missed.
                execute_slot(c, meta, *due[0])
                m.report(c)
                continue
            # Short interruptible sleep. Slots stay aligned to their original anchor.
            wait_until = [meta["deadline_utc_epoch"]]
            for _, interval, _, _ in schedules(meta):
                slot=math.floor((now-meta["anchor_utc_epoch"])/interval)
                wait_until.append(meta["anchor_utc_epoch"]+(slot+1)*interval)
            m.STOP_EVENT.wait(min(5,max(.05,min(wait_until)-now)))
        # Service TERM preserves the original campaign for restart; user stop is
        # persisted by JobStore/worker rather than extending or completing it.
        m.report(c)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM,lambda *_:m.STOP_EVENT.set())
    signal.signal(signal.SIGINT,lambda *_:m.STOP_EVENT.set())
if __name__ in ("__main__", "<run_path>"):
    run()
