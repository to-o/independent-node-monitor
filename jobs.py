#!/usr/bin/env python3
"""Private, single-worker campaign queue. Web callers never open proxy credentials."""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import time
import uuid

MIB = 1024 * 1024
SITES = ("google", "openai")
CONFIG_KEYS = frozenset(("name", "interval_minutes", "download_interval_minutes",
                        "duration_hours", "download_budget_mib", "budget_mib",
                        "download_bytes", "download_nodes_per_round", "node_ids", "sites"))
TERMINAL = frozenset(("completed", "stopped", "failed"))
STARTABLE = frozenset(("queued", "running", "stopping"))
JOB_ID = re.compile(r"[a-f0-9]{32}")
NODE_ID = re.compile(r"[A-Za-z0-9_-]{1,80}")


def utc(root=None):
    raw = time.time()
    offset = float(os.environ.get("NODE_MONITOR_CLOCK_OFFSET", "0"))
    if root and (root / "campaign.json").exists():
        try:
            meta = read_json(root / "campaign.json")
            offset = float(meta["offset_seconds"])
            boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            if meta.get("boot_id") == boot:
                raw = float(meta["anchor_utc_epoch"]) + (time.clock_gettime(time.CLOCK_BOOTTIME) - float(meta["anchor_boottime"])) + offset
        except (KeyError, OSError, ValueError, TypeError):
            pass
    return dt.datetime.fromtimestamp(raw-offset, dt.timezone.utc).isoformat(timespec="seconds")


def private_directory(path, *, create=False):
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("state directories must be private, owner-only ordinary directories")
    return path


def atomic_json(path, value):
    tmp = path.with_name("." + path.name + "-" + uuid.uuid4().hex)
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(value, f, ensure_ascii=False, indent=2, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        dfd = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    finally:
        tmp.unlink(missing_ok=True)


def read_json(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, encoding="utf-8") as f:
        return json.load(f)


@contextlib.contextmanager
def file_lock(path, *, blocking=True):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield
    finally:
        os.close(fd)


def inventory(path):
    data = read_json(path)
    if not isinstance(data, list) or not data or len(data) > 512:
        raise ValueError("invalid authorized node inventory")
    ids, ports, rows = set(), set(), []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError("invalid authorized node metadata")
        id_, port, factor, name = (item.get(k) for k in ("id", "port", "factor", "name"))
        if (not isinstance(id_, str) or not NODE_ID.fullmatch(id_) or id_ in ids or
                isinstance(port, bool) or not isinstance(port, int) or not 1024 <= port <= 65535 or
                port == 21999 or port in ports or isinstance(factor, bool) or
                not isinstance(factor, (int, float)) or not math.isfinite(factor) or not 0 < factor <= 1000 or
                not isinstance(name, str) or not name or len(name) > 300 or
                any(ord(x) < 32 or ord(x) == 127 for x in name)):
            raise ValueError("invalid authorized node metadata")
        ids.add(id_)
        ports.add(port)
        rows.append(dict(id=id_, port=port, factor=factor, name=name))
    return rows


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def _file_digest(path, private_mode=None):
    """Hash trusted owner-only bytes without exporting file contents."""
    flags = os.O_RDONLY | os.O_NOFOLLOW
    fd = os.open(path, flags)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or (private_mode is not None and
                (info.st_uid != os.getuid() or info.st_mode & private_mode)):
            raise ValueError("runtime version requires trusted regular files")
        h = hashlib.sha256()
        for chunk in iter(lambda: stream.read(MIB), b""):
            h.update(chunk)
        return h.hexdigest()


def runtime_fingerprints(root):
    # A change to the actual transport, its binary or measurement rules is
    # a new version even when the node display name/ID is unchanged. Do not
    # put these credential-derived fingerprints into job.json or exports.
    source = Path(__file__).resolve().parent
    rules = {}
    for name in ("monitor.py", "supervisor.py", "network_metrics.py", "diagnostics.py", "quality.py"):
        path = source / name
        if path.is_file():
            rules[name] = _file_digest(path)
    private_directory(root / "core")
    private_directory(root / "bin")
    return {"template": _file_digest(root / "core" / "config.yaml", 0o077),
            "core": _file_digest(root / "bin" / "mihomo", 0o022),
            "rules": digest(rules)}


def refresh_runtime_version(root):
    """Worker-owned private manifest; Web reads only the opaque version ID."""
    public = root / ".runtime-version.json"
    private = root / ".runtime-fingerprints.json"
    fingerprints = runtime_fingerprints(root)
    prior = read_json(private) if private.exists() else None
    visible = read_json(public) if public.exists() else None
    if (isinstance(prior, dict) and prior.get("fingerprints") == fingerprints and
            isinstance(prior.get("version"), str) and JOB_ID.fullmatch(prior["version"]) and
            visible == {"version":prior["version"]}):
        return prior
    value = {"version": uuid.uuid4().hex, "fingerprints": fingerprints}
    atomic_json(private, value)
    atomic_json(public, {"version":value["version"]})
    return value


def int_config(config, field, default, low, high):
    value = config.get(field, default)
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{field} must be an integer in [{low}, {high}]")
    return value


def normalize(config, rows):
    if not isinstance(config, dict) or set(config) - CONFIG_KEYS:
        raise ValueError("unsupported configuration fields")
    name = config.get("name", "")
    if not isinstance(name, str) or len(name) > 100 or any(ord(c) < 32 for c in name):
        raise ValueError("name must be a short string")
    if "budget_mib" in config:
        if "download_budget_mib" in config and config["download_budget_mib"] != config["budget_mib"]:
            raise ValueError("conflicting download budgets")
        config = {**config, "download_budget_mib": config["budget_mib"]}
    ids = config.get("node_ids", [])
    sites = config.get("sites", list(SITES))
    known_ids = {n["id"] for n in rows}
    if not isinstance(ids, list) or any(not isinstance(x, str) or x not in known_ids for x in ids):
        raise ValueError("node_ids must contain authorized inventory identifiers")
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate node identifiers")
    if (not isinstance(sites, list) or not sites or any(not isinstance(s, str) or s not in SITES for s in sites) or
            len(sites) != len(set(sites))):
        raise ValueError("sites must be a nonempty subset of google/openai")
    selected = set(ids) or known_ids
    interval = int_config(config, "interval_minutes", 10, 5, 1440)
    download_interval = int_config(config, "download_interval_minutes", 30, 0, 1440)
    if 0 < download_interval < 10:
        raise ValueError("download interval must be 0 (disabled) or at least 10 minutes")
    duration = int_config(config, "duration_hours", 24, 1, 168)
    # The rate limiter has a worst-case ceiling of two starts/second regardless of threads.
    if len(selected) * len(sites) / 2 >= interval * 60:
        raise ValueError("site sampling cadence cannot fit the minimum probe start time")
    return {
        "name": name.strip() or "节点稳定性测试",
        "node_ids": [n["id"] for n in rows if n["id"] in selected],
        "sites": [s for s in SITES if s in sites], "interval_minutes": interval,
        "download_interval_minutes": download_interval, "duration_hours": duration,
        "download_budget_mib": int_config(config, "download_budget_mib", 160, 0, 4096),
        "download_bytes": int_config(config, "download_bytes", MIB, 256*1024, 16*MIB),
        "download_nodes_per_round": int_config(config, "download_nodes_per_round", 2, 1, 8),
    }


class JobStore:
    """The argument is the existing private runtime ROOT, not ROOT/jobs."""

    def __init__(self, root):
        self.root = Path(os.path.abspath(Path(root).expanduser()))
        source = Path(__file__).resolve().parent
        if self.root == source or source in self.root.parents or any(
                (p / ".git").exists() for p in (self.root, *self.root.parents)):
            raise ValueError("job state must be outside the source tree")
        private_directory(self.root)
        self.jobs = private_directory(self.root / "jobs", create=True)
        self.lock = self.jobs / ".store.lock"

    def job_path(self, job_id):
        if not isinstance(job_id, str) or not JOB_ID.fullmatch(job_id):
            raise KeyError("job not found")
        path = self.jobs / job_id
        if not path.exists() or path.is_symlink():
            raise KeyError("job not found")
        return private_directory(path)

    def _get(self, job_id):
        return read_json(self.job_path(job_id) / "job.json")

    def get(self, job_id):
        return self._get(job_id)

    def list(self):
        records = []
        for entry in self.jobs.iterdir():
            if JOB_ID.fullmatch(entry.name) and entry.is_dir() and not entry.is_symlink():
                try:
                    records.append(self._get(entry.name))
                except FileNotFoundError:
                    # The directory can briefly exist before its first atomic metadata write.
                    continue
        return sorted(records, key=lambda j: (j["created_utc"], j["id"]), reverse=True)

    def create(self, config):
        rows = inventory(self.root / "nodes.json")
        normalized = normalize(config, rows)
        try:
            version = read_json(self.root / ".runtime-version.json")["version"]
            if not isinstance(version, str) or not JOB_ID.fullmatch(version):
                raise ValueError("invalid runtime version")
        except (FileNotFoundError, KeyError, TypeError, ValueError):
            raise ValueError("测试运行环境尚未就绪；等待 worker 校验后再创建任务") from None
        with file_lock(self.lock):
            # Only one active job plus one queued job is needed for ordinary use, but allow
            # a bounded backlog instead of unlimited credential/data copies.
            if sum(j["status"] in STARTABLE for j in self.list()) >= 10:
                raise ValueError("too many unfinished tasks")
            jid = uuid.uuid4().hex
            path = self.jobs / jid
            private_directory(path, create=True)
            job = dict(id=jid, status="queued", created_utc=utc(self.root), started_utc=None,
                       finished_utc=None, error=None, config=normalized,
                       inventory_version=digest(rows), template_version=version)
            atomic_json(path / "job.json", job)
            return job

    def stop(self, job_id):
        with file_lock(self.lock):
            job = self._get(job_id)
            if job["status"] == "queued":
                job.update(status="stopped", finished_utc=utc(self.root))
            elif job["status"] == "running":
                job["status"] = "stopping"
            else:
                return job
            atomic_json(self.job_path(job_id) / "job.json", job)
            return job

    def claim(self, job_id):
        with file_lock(self.lock):
            job = self._get(job_id)
            if job["status"] != "queued":
                return None
            if any(j["status"] in ("running", "stopping") for j in self.list()):
                return None
            job.update(status="running", started_utc=utc(self.root))
            atomic_json(self.job_path(job_id) / "job.json", job)
            return job

    def finish(self, job_id, status, error=None):
        if status not in TERMINAL:
            raise ValueError("invalid worker completion")
        with file_lock(self.lock):
            job = self._get(job_id)
            if job["status"] in TERMINAL:
                return job
            if job["status"] == "stopping":
                status = "stopped"
                error = None
            job.update(status=status, finished_utc=utc(self.root), error=error)
            atomic_json(self.job_path(job_id) / "job.json", job)
            return job


def baseline_finished(root):
    path = root / "campaign.json"
    if not path.exists():
        return True
    try:
        return read_json(path).get("state") in ("complete", "stopped")
    except (OSError, ValueError, AttributeError):
        return False


def ports_available(nodes):
    opened = []
    try:
        for port in [21999, *(n["port"] for n in nodes)]:
            s = socket.socket()
            opened.append(s)
            s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        for s in opened:
            s.close()


def private_copy(source, dest, mode):
    # No configuration text is emitted; copy bytes only from known authorized template paths.
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW)
    tmp = dest.with_name("." + dest.name + "-" + uuid.uuid4().hex)
    try:
        with os.fdopen(fd, "rb") as src:
            info = os.fstat(src.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or (info.st_mode & (0o077 if mode == 0o600 else 0o022)):
                raise ValueError("template is not an owner-only regular file")
            out_fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
            with os.fdopen(out_fd, "wb") as out:
                shutil.copyfileobj(src, out)
                out.flush()
                os.fsync(out.fileno())
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)


def prepare_job(store, job):
    root = store.root
    path = store.job_path(job["id"])
    marker = path / ".prepared.json"
    if marker.exists():
        # Resume the same snapshot; never silently replace the runtime on restart.
        selected = inventory(path / "nodes.json")
        saved = read_json(marker)
        if (read_json(path / "config.json") != job["config"] or
                [n["id"] for n in selected] != job["config"]["node_ids"] or
                not job.get("template_version") or saved.get("version") != job["template_version"] or
                saved.get("fingerprints") != runtime_fingerprints(path) or
                saved.get("inventory") != digest(selected)):
            raise ValueError("stored task snapshot changed or runtime version cannot be verified")
        return selected
    rows = inventory(root / "nodes.json")
    manifest = refresh_runtime_version(root)
    if job.get("template_version") != manifest["version"]:
        raise ValueError("authorized runtime changed or was not frozen; create a new task")
    if digest(rows) != job["inventory_version"]:
        raise ValueError("authorized node inventory changed; create a new task")
    if normalize(job["config"], rows) != job["config"]:
        raise ValueError("invalid stored task parameters")
    selected = [n for n in rows if n["id"] in job["config"]["node_ids"]]
    # Retain the full private fixed-listener template; the sampler only uses selected IDs.
    private_directory(root / "core")
    private_directory(root / "bin")
    private_directory(path / "core", create=True)
    private_directory(path / "bin", create=True)
    private_copy(root / "core" / "config.yaml", path / "core" / "config.yaml", 0o600)
    private_copy(root / "bin" / "mihomo", path / "bin" / "mihomo", 0o700)
    atomic_json(path / "nodes.json", selected)
    atomic_json(path / "config.json", job["config"])
    # Check the copied bytes, not merely file names/metadata. This also
    # detects a concurrent template replacement during the snapshot copy.
    if runtime_fingerprints(path) != manifest["fingerprints"]:
        raise ValueError("runtime changed during preparation")
    atomic_json(marker, {"prepared_utc": utc(root), "listener_ports": [n["port"] for n in rows],
                         "version": manifest["version"], "fingerprints": manifest["fingerprints"],
                         "inventory": digest(selected)})
    return selected


def stop_snapshot(path):
    """Reconcile durable interrupted rows after the owned supervisor has exited."""
    db_path = path / "monitor.sqlite3"
    if db_path.is_file() and not db_path.is_symlink():
        with contextlib.closing(sqlite3.connect(db_path, timeout=5)) as db:
            for table in ("slots", "download_slots"):
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                    db.execute(f"UPDATE {table} SET status='interrupted',note='task stopped' WHERE status='running'")
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='rounds'").fetchone():
                db.execute("UPDATE rounds SET status='interrupted',note='task stopped',end=? WHERE status='running'",
                           (utc(path),))
            db.commit()
    campaign = path / "campaign.json"
    if campaign.exists():
        meta = read_json(campaign)
        if meta.get("state") != "complete":
            meta.update(state="stopped",stopped_utc=utc(path))
            atomic_json(campaign,meta)


def refresh_stopped_report(path):
    if not (path/"monitor.sqlite3").is_file() or not (path/"campaign.json").is_file():
        return
    try:
        # Independent report-only process: no test network or proxy listener.
        subprocess.run([sys.executable,str(Path(__file__).resolve().with_name("monitor.py")),"--report"],
                       env={**os.environ,"NODE_MONITOR_STATE":str(path)},stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL,check=False,timeout=30)
    except (OSError,subprocess.TimeoutExpired):
        pass  # derived data must not prevent task stop


class Worker:
    def __init__(self, store, *, poll=2):
        self.store = store
        self.poll = poll
        self.shutdown = False

    def request_shutdown(self, *_):
        self.shutdown = True

    def _child(self, job):
        path = self.store.job_path(job["id"])
        env = {**os.environ, "NODE_MONITOR_STATE": str(path)}
        baseline = self.store.root / "campaign.json"
        if baseline.exists():
            meta = read_json(baseline)
            env.setdefault("NODE_MONITOR_CLOCK_OFFSET", str(meta.get("offset_seconds", 0)))
            env.setdefault("NODE_MONITOR_CLOCK_UNCERTAINTY", str(meta.get("offset_uncertainty_seconds", 0)))
            env.setdefault("NODE_MONITOR_WIFI_PROFILE", str(meta.get("wifi_profile") or ""))
            env.setdefault("NODE_MONITOR_INTERFACE", str(meta.get("interface") or "wlo1"))
        if env.get("NODE_MONITOR_INTERFACE", "wlo1") != "wlo1" or not env.get("NODE_MONITOR_WIFI_PROFILE"):
            raise ValueError("worker requires an explicit approved wlo1 Wi-Fi profile")
        cmd = [sys.executable, str(Path(__file__).resolve().with_name("supervisor.py"))]
        with (path / "worker.log").open("ab") as log:
            proc = subprocess.Popen(cmd, env=env, stdout=log, stderr=log, start_new_session=True)
            try:
                while proc.poll() is None:
                    stopping = self.store.get(job["id"])["status"] == "stopping"
                    if self.shutdown or stopping:
                        break
                    time.sleep(self.poll)
            finally:
                if proc.poll() is None:
                    # Supervisor handles TERM to preserve slots. Kill only our own child
                    # process group if it cannot exit; never target a port or foreign PID.
                    proc.terminate()
                    try:
                        proc.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                        proc.wait()
        return proc.returncode

    def step(self):
        active = sorted((j for j in self.store.list() if j["status"] in STARTABLE),
                        key=lambda j: (j["status"] == "queued", j["created_utc"], j["id"]))
        if not active or not baseline_finished(self.store.root):
            return False
        job = active[0]
        if job["status"] == "stopping":
            path=self.store.job_path(job["id"])
            stop_snapshot(path)
            self.store.finish(job["id"], "stopped")
            refresh_stopped_report(path)
            return True
        # Check all template listeners before claiming a new run, not only chosen nodes.
        # No existing services or processes are altered.
        marker = self.store.job_path(job["id"]) / ".prepared.json"
        if marker.exists():
            listeners = [{"port": p} for p in read_json(marker)["listener_ports"]]
        else:
            listeners = inventory(self.store.root / "nodes.json")
        # A completed deadline can be finalized without opening any network socket.
        campaign = self.store.job_path(job["id"]) / "campaign.json"
        past_deadline = False
        if campaign.exists():
            try:
                meta = read_json(campaign)
                boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
                now = (meta["anchor_utc_epoch"] + time.clock_gettime(time.CLOCK_BOOTTIME) - meta["anchor_boottime"]
                       if boot == meta["boot_id"] else time.time()-meta["offset_seconds"])
                past_deadline = now >= meta["deadline_utc_epoch"]
            except (KeyError, OSError, ValueError, TypeError):
                pass
        if not past_deadline and not ports_available(listeners):
            return False
        if job["status"] == "queued":
            job = self.store.claim(job["id"])
            if job is None:
                return False
        try:
            prepare_job(self.store, job)
            if self.store.get(job["id"])["status"] == "stopping":
                self.store.finish(job["id"], "stopped")
                return True
            if self.shutdown:
                return False
            rc = self._child(job)
            if self.shutdown and self.store.get(job["id"])["status"] != "stopping":
                # Keep running state on service restart. Supervisor metadata keeps
                # the original anchor/deadline and marks interrupted slots.
                return False
            path = self.store.job_path(job["id"]) / "campaign.json"
            completed = path.exists() and read_json(path).get("state") == "complete"
            if self.store.get(job["id"])["status"] == "stopping":
                path=self.store.job_path(job["id"])
                stop_snapshot(path)
                self.store.finish(job["id"], "stopped")
                refresh_stopped_report(path)
            elif rc == 0 and completed:
                self.store.finish(job["id"], "completed")
            else:
                self.store.finish(job["id"], "failed", "measurement supervisor exited")
        except Exception as exc:
            # Do not export exceptions which may contain a private path or credentials.
            self.store.finish(job["id"], "failed", type(exc).__name__)
        return True

    def run(self):
        with file_lock(self.store.jobs / ".worker.lock", blocking=False):
            # Publish a version even while the existing baseline is running,
            # so a user may queue new jobs without Web opening the template.
            previous_signature = None
            while not self.shutdown:
                try:
                    root = self.store.root
                    paths = (root / "core" / "config.yaml", root / "bin" / "mihomo")
                    signature = tuple((x.stat().st_ino, x.stat().st_mtime_ns, x.stat().st_ctime_ns, x.stat().st_size) for x in paths)
                    if signature != previous_signature or not all((root / name).is_file() for name in (".runtime-version.json",".runtime-fingerprints.json")):
                        refresh_runtime_version(root)
                        previous_signature = signature
                except (OSError, ValueError):
                    # Invalid/missing inputs are not authorized for new work.
                    (self.store.root / ".runtime-version.json").unlink(missing_ok=True)
                    previous_signature = None
                try:
                    complete = self.step()
                except (OSError, ValueError, KeyError):
                    complete = False
                if not complete and not self.shutdown:
                    time.sleep(self.poll)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["worker"])
    parser.add_argument("--root", "--state", type=Path, default=os.environ.get("NODE_MONITOR_STATE"))
    args = parser.parse_args()
    if not args.root:
        parser.error("--root or NODE_MONITOR_STATE is required")
    worker = Worker(JobStore(args.root))
    signal.signal(signal.SIGTERM, worker.request_shutdown)
    signal.signal(signal.SIGINT, worker.request_shutdown)
    try:
        worker.run()
    except BlockingIOError:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
