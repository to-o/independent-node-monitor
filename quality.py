"""Read-only HTTPS quality aggregation, transparent scoring and opt-in ICMP.

No proxy configuration or remote credentials are needed. The SQLite database
belongs to one campaign/task; only measurement metadata is read.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
import ipaddress
import math
import os
from pathlib import Path
import re
import sqlite3
import statistics
import subprocess
from typing import Iterable

SITES = ("google", "openai")
SITE_KINDS = {"legacy", "sites"}
NOT_ATTEMPTED = {"reserved", "skipped", "not_tested", "not_attempted", "pending",
                 "wifi_unavailable", "missed", "interrupted", "invalid", "running",
                 "budget_exhausted", "budget_skipped", "cancelled"}
SLOT_INVALID = {"wifi_unavailable", "missed", "interrupted", "invalid", "skipped",
                "cancelled", "budget_exhausted"}
SCORE_VERSION = 1
SAMPLE_THRESHOLD = 20
SPAN_THRESHOLD_HOURS = 12.0
SCORE_NOTES = (
    "HTTPS 失败率为选定站点的请求失败率，不是 ICMP 丢包率。",
    "ICMP 只反映到节点服务器的直接线路；仅至少一包回复的有效探测参与辅助统计，无回复、未支持均不扣代理分。",
    "时延分布只统计有效轮次中的成功请求；抖动为 P95-P50（至少两个样本）。",
    "缺失分项不记零，按可用权重重归一；置信由覆盖、样本量、时间跨度及可用权重给出。",
    "最终分 = 原始分 × (0.70 + 0.30 × 置信比例)。无实际测量时不评分。",
    "OpenAI 成功仅表示无密钥 API 入口的预期鉴权响应，不表示 ChatGPT 登录或模型调用通过。",
)


def _finite(value, positive=False):
    if value is None or isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    if not math.isfinite(value) or value < 0 or (positive and value <= 0):
        return None
    return value


def _round(value, digits=2):
    return None if value is None else round(value, digits)


def _pct(count, denominator):
    return _round(100 * count / denominator) if denominator else None


def _percentile(values, quantile):
    """Nearest rank (P50 is the conventional statistical median)."""
    if not values:
        return None
    values = sorted(values)
    if quantile == .5:
        return statistics.median(values)
    return values[max(0, min(len(values)-1, math.ceil(quantile * len(values))-1))]


def _distribution(values):
    clean = sorted(x for v in values if (x := _finite(v)) is not None)
    p50, p95 = _percentile(clean, .5), _percentile(clean, .95)
    return {
        "count": len(clean),
        "p50": _round(p50),
        "p95": _round(p95),
        "p99": _round(_percentile(clean, .99)),
        "jitter": _round(max(0, p95-p50)) if len(clean) >= 2 else None,
        "stddev": _round(statistics.pstdev(clean)) if len(clean) >= 2 else None,
    }


def _time(value):
    if not value:
        return None
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return stamp.timestamp()
    except (ValueError, TypeError, OverflowError):
        return None


def _span(rows):
    stamps = [x for r in rows if (x := _time(r.get("stamp"))) is not None]
    return (max(stamps)-min(stamps))/3600 if stamps else 0.0


def _options(planned_slots, sites):
    if planned_slots is not None and (
            isinstance(planned_slots, bool) or not isinstance(planned_slots, int) or planned_slots < 0):
        raise ValueError("planned_slots must be a nonnegative integer or None")
    selected = list(SITES if sites is None else sites)
    if len(set(selected)) != len(selected) or any(site not in SITES for site in selected):
        raise ValueError("sites must contain distinct supported website names")
    return [site for site in SITES if site in selected]


def _rows(conn, table, required, optional):
    # Identifiers derive only from fixed internal constant lists.
    columns = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
    if not columns:
        return []
    if set(required)-columns:
        raise ValueError(f"Unsupported measurement schema: {table}")
    fields = list(required) + [k if k in columns else f"NULL AS {k}" for k in optional]
    return [dict(r) for r in conn.execute(f"SELECT {','.join(fields)} FROM {table}")]


def _ordered_round(round_):
    # Website and download slots have their own counters. Legacy rounds can
    # have no slot; use their recorded round ID for a stable order.
    slot = round_.get("slot")
    return (slot if slot is not None else round_["id"], round_["id"])


def _snapshot(db_path):
    """Take one read-only snapshot of metrics; never select network/config fields."""
    db_path = Path(db_path)
    if not db_path.exists():
        return dict(rounds={}, samples={}, website_rounds=[], website_slots=[],
                    download_slots=[], slots=[], valid_ids=set(), endpoint_probes={})
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=5)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        rounds = _rows(conn, "rounds", ("id", "status"), ("slot", "kind", "start", "end"))
        samples = _rows(conn, "samples", ("round_id", "node", "site", "status"),
                        ("stamp", "http", "ms", "connect_ms", "ttfb", "body_ms", "bytes",
                         "mbps", "weighted", "error_kind", "raw_utc"))
        slots = _rows(conn, "slots", ("slot", "status"),
                      ("planned_utc", "actual_utc", "round_id", "raw_utc"))
        download_slots = _rows(conn, "download_slots", ("slot", "status"),
                               ("planned_utc", "actual_utc", "round_id", "raw_utc", "node", "node_id"))
        endpoint_probes = _rows(conn, "endpoint_probes", ("round_id", "node", "status"),
                               ("stamp", "tx", "rx", "loss_pct", "rtt_avg_ms", "rtt_jitter_ms"))
    for sl in slots:
        sl["kind"] = "sites"
    for sl in download_slots:
        sl["kind"] = "download"
    all_slots = slots + download_slots
    slot_by_round = {s["round_id"]: s for s in all_slots if s["round_id"] is not None}
    for r in rounds:
        sl = slot_by_round.get(r["id"])
        if r.get("kind") is None:
            r["kind"] = sl["kind"] if sl and sl["kind"] == "download" else "legacy"
        if r.get("slot") is None and sl:
            r["slot"] = sl["slot"]
        r["valid"] = (r["status"] == "complete" and
                      (not sl or sl["status"] not in SLOT_INVALID) and
                      r["kind"] in SITE_KINDS | {"download"})
    by_id = {r["id"]: r for r in rounds}
    # A restarted slot is one measurement opportunity, not two. Keep the
    # newest completed attempt in that slot, separately for each schedule.
    chosen = {}
    for r in rounds:
        if not r["valid"]:
            continue
        kind = "sites" if r["kind"] in SITE_KINDS else "download"
        key = (kind, "slot", r["slot"]) if r["slot"] is not None else (kind, "round", r["id"])
        if key not in chosen or r["id"] > chosen[key]["id"]:
            chosen[key] = r
    valid_ids = {r["id"] for r in chosen.values()}
    # Download rounds can legitimately run endpoint ICMP even after the
    # payload budget is exhausted. Such rounds are never website/download
    # attempts, but their independently observed endpoint results remain valid.
    endpoint_ids = valid_ids | {
        r["id"] for r in rounds if r["kind"] == "download" and
        (r["status"] == "budget_exhausted" or
         (r["status"] == "complete" and
          slot_by_round.get(r["id"], {}).get("status") == "budget_exhausted")) and
        slot_by_round.get(r["id"], {}).get("status") not in (SLOT_INVALID - {"budget_exhausted"})
    }
    website_rounds = sorted((r for r in chosen.values() if r["kind"] in SITE_KINDS),
                            key=_ordered_round)
    samples_by_node = defaultdict(list)
    for row in samples:
        r = by_id.get(row["round_id"])
        row["valid_round"] = row["round_id"] in valid_ids
        row["slot"] = r.get("slot") if r else None
        row["kind"] = r["kind"] if r else "unknown"
        samples_by_node[row.pop("node")].append(row)
    endpoint_by_node = defaultdict(list)
    for endpoint in endpoint_probes:
        endpoint["valid_round"] = endpoint["round_id"] in endpoint_ids
        endpoint_by_node[endpoint.pop("node")].append(endpoint)
    website_slots = slots
    if not website_slots:
        website_slots = [{"slot": r.get("slot") if r.get("slot") is not None else r["id"],
                          "round_id": r["id"], "kind": "sites", "status": r["status"],
                          "planned_utc": None, "actual_utc": r.get("start"), "raw_utc": None}
                         for r in rounds if r["kind"] in SITE_KINDS]
    if not download_slots:
        download_slots = [{"slot": r.get("slot") if r.get("slot") is not None else r["id"],
                           "round_id": r["id"], "kind": "download", "status": r["status"],
                           "planned_utc": None, "actual_utc": r.get("start"), "raw_utc": None}
                          for r in rounds if r["kind"] == "download"]
    timeline = sorted(website_slots + download_slots,
                      key=lambda s: (s.get("planned_utc") or s.get("actual_utc") or "",
                                     s["kind"], s["slot"]))
    return dict(rounds=by_id, samples=dict(samples_by_node), website_rounds=website_rounds,
                website_slots=website_slots, download_slots=download_slots,
                slots=timeline, valid_ids=valid_ids, endpoint_probes=dict(endpoint_by_node))


def _attempt(row):
    return row.get("status") is not None and row["status"] not in NOT_ATTEMPTED


def _site_metrics(rows):
    success = [r for r in rows if r["status"] == "ok"]
    attempts, ok = len(rows), len(success)
    status_counts = dict(sorted(Counter(r["status"] for r in rows).items()))
    return {
        "attempts": attempts, "ok": ok,
        "success_pct": _pct(ok, attempts), "failure_pct": _pct(attempts-ok, attempts),
        "status_counts": status_counts,
        "total": _distribution(r["ms"] for r in success),
        "connect": _distribution(r["connect_ms"] for r in success),
        "ttfb": _distribution(r["ttfb"] for r in success),
        "body": _distribution(r["body_ms"] for r in success),
    }


def _download_metrics(rows):
    attempts = [r for r in rows if _attempt(r)]
    successful = [r for r in attempts if r["status"] == "ok"]
    speed = [_finite(r["mbps"], positive=True) for r in successful]
    speed = [x for x in speed if x is not None]
    median = statistics.median(speed) if speed else None
    # Inclusive IQR scales sensibly for small samples; stability is scored only
    # after three valid downloads, and is not treated as zero when unobserved.
    if len(speed) >= 2:
        quartiles = statistics.quantiles(speed, n=4, method="inclusive")
        volatility = 100 * (quartiles[2]-quartiles[0])/median
    else:
        volatility = None
    return {
        "attempts": len(attempts), "ok": len(successful), "samples": len(speed),
        "success_pct": _pct(len(successful), len(attempts)),
        "reserved": sum(r["status"] == "reserved" for r in rows),
        "mbps": _distribution(speed), "mbps_median": _round(median),
        "volatility_pct": _round(volatility),
        "status_counts": dict(sorted(Counter(r["status"] for r in rows).items())),
        "bytes": int(sum(_finite(r["bytes"]) or 0 for r in attempts)),
    }


def _icmp_metrics(rows):
    valid = [r for r in rows if r["valid_round"]]
    replied = []
    for row in valid:
        tx = _finite(row.get("tx"), positive=True)
        rx = _finite(row.get("rx"), positive=True)
        if row["status"] == "ok" and tx is not None and rx is not None and rx <= tx:
            replied.append((row, tx, rx))
    sent = sum(tx for _, tx, _ in replied)
    received = sum(rx for _, _, rx in replied)
    avg_values = [(x, rx) for row, _, rx in replied
                  if (x := _finite(row.get("rtt_avg_ms"))) is not None]
    jitters = [x for row, _, _ in replied
               if (x := _finite(row.get("rtt_jitter_ms"))) is not None]
    avg = sum(x*rx for x, rx in avg_values)/sum(rx for _, rx in avg_values) if avg_values else None
    return {
        "kind": "icmp_direct_server", "probes": len(valid), "samples": len(replied),
        "tx": int(sent) if replied else None, "rx": int(received) if replied else None,
        "loss_pct": _pct(sent-received, sent),
        "rtt_avg_ms": _round(avg), "jitter_ms": _round(statistics.median(jitters)) if jitters else None,
        "no_reply_samples": sum(r["status"] == "no_reply" for r in valid),
        "status_counts": dict(sorted(Counter(r["status"] for r in valid).items())),
        "note": "仅统计有回复样本的发送/接收比；平均 RTT 按回复包数加权，抖动为各次 ICMP RTT mdev 的中位数；不代表代理 HTTPS 丢包。",
    }


def _factor_from_samples(rows):
    # Only a successful complete payload gives the actual requested length;
    # never infer a multiplier from a partially downloaded/failed transfer.
    estimates = []
    for row in rows:
        if row["site"] != "download" or row["status"] != "ok" or not row["valid_round"]:
            continue
        payload = _finite(row.get("bytes"), positive=True)
        weighted = _finite(row.get("weighted"), positive=True)
        if payload is not None and weighted is not None:
            estimates.append(weighted/payload)
    # A changed factor cannot be faithfully represented by one old estimate.
    if not estimates or max(estimates)-min(estimates) > .001:
        return None
    return _round(statistics.median(estimates), 4)


def _linear(value, good, bad):
    if value is None:
        return None
    return min(100.0, max(0.0, 100*(bad-value)/(bad-good)))


def _mean_present(values):
    values = [v for v in values if v is not None]
    return statistics.mean(values) if values else None


def _components(selected, metrics, download, selected_pct, longest, factor):
    comps = []

    def add(key, label, weight, value, explanation):
        value = _round(max(0, min(100, value))) if value is not None else None
        comps.append(dict(key=key, label=label, weight=weight, value=value,
                          available=value is not None,
                          weighted=_round(weight*value/100) if value is not None else None,
                          explanation=explanation))
    if len(selected) == 2:
        add("dual_reliability", "双站成功率", 35, selected_pct, "同轮两站均通过的百分比")
        for site in selected:
            add(site+"_reliability", site.title()+" 成功率", 10,
                metrics[site]["success_pct"], "该站通过次数 / 实测次数")
    elif len(selected) == 1:
        site = selected[0]
        add(site+"_reliability", site.title()+" 成功率", 55,
            metrics[site]["success_pct"], "单站任务使用本网站点可靠性")
    else:
        add("download_reliability", "下载成功率", 55, download["success_pct"], "完整下载次数 / 实测次数")
    latency = _mean_present(metrics[s]["total"]["p95"] for s in selected)
    jitter = _mean_present(metrics[s]["total"]["jitter"] for s in selected)
    add("failure_streak", "连续失败", 10 if selected else 0,
        max(0, 100-10*longest) if selected and longest is not None else None,
        "100 - 10 × 最长已观察连续失败轮次，最低0；缺测断开连续段")
    add("latency", "P95 总耗时", 15 if selected else 0, _linear(latency, 150, 2000),
        "选定站点 P95 总耗时均值，≤150ms 满分，≥2000ms 零分，区间线性")
    add("jitter", "时延抖动", 8 if selected else 0, _linear(jitter, 20, 500),
        "选定站点 P95-P50 均值，≤20ms 满分，≥500ms 零分，区间线性")
    speed = download["mbps_median"]
    add("throughput", "下载吞吐", 7 if selected else 33,
        min(100, speed*2) if speed is not None else None,
        "短下载中位数，50Mbps 及以上满分，以下线性")
    add("throughput_stability", "吞吐波动", 3 if selected else 10,
        _linear(download["volatility_pct"], 5, 100) if download["samples"] >= 3 else None,
        "至少三次成功测速；IQR/中位数 ≤5% 满分，≥100% 零分，区间线性")
    add("traffic_efficiency", "流量倍率", 2,
        min(100, 100/factor) if factor is not None else None,
        "1倍或更低满分，高倍率按 100 / 倍率计分")
    return [c for c in comps if c["weight"] > 0]


def _summarize(snap, node_id, name, factor, planned_slots, selected, full=False):
    raw = snap["samples"].get(node_id, [])
    website_rounds = snap["website_rounds"]
    website_ids = {r["id"] for r in website_rounds}
    website_rows = [r for r in raw if r["valid_round"] and r["round_id"] in website_ids
                    and r["site"] in selected and _attempt(r)]
    download_rows = [r for r in raw if r["valid_round"] and r["site"] == "download"]
    by_site = {s: _site_metrics([r for r in website_rows if r["site"] == s])
               if s in selected else None for s in SITES}
    download = _download_metrics(download_rows)
    endpoint_rows = snap["endpoint_probes"].get(node_id, [])
    icmp = _icmp_metrics(endpoint_rows)
    factor = _finite(factor, positive=True)
    if factor is None:
        factor = _factor_from_samples(download_rows)
    per_round = defaultdict(dict)
    for row in website_rows:
        per_round[row["round_id"]][row["site"]] = row
    compared = successes = 0
    streak = longest = 0
    previous_slot = None
    latest = None
    paired_rows = []
    for r in website_rounds if selected else []:
        slot = r.get("slot")
        if previous_slot is not None and slot is not None and slot != previous_slot+1:
            streak = 0
        previous_slot = slot
        pair = per_round[r["id"]]
        if not all(s in pair for s in selected):
            streak = 0
            latest = None
            continue
        compared += 1
        rows = [pair[s] for s in selected]
        paired_rows.extend(rows)
        if all(row["status"] == "ok" for row in rows):
            successes += 1
            streak = 0
        else:
            streak += 1
            longest = max(streak, longest)
        latest = streak
    selected_pct = _pct(successes, compared) if selected else None
    observed = len({s["slot"] for s in snap["website_slots"]}) if selected else len(
        {s["slot"] for s in snap["download_slots"]})
    # Download work is rotated among nodes, not assigned to every node each
    # download slot. Do not count other nodes' allotted slots as missing.
    expected = len(website_rounds) if selected else len(
        {r["round_id"] for r in download_rows if _attempt(r) or r["status"] == "reserved"})
    if not selected:
        observed = max(observed, expected)
    evidence = compared if selected else download["attempts"]
    coverage = _pct(min(evidence, expected), expected)
    observed_coverage = _pct(min(evidence, observed), observed) if selected else None
    planned_coverage = _pct(min(evidence, planned_slots), planned_slots) if (
        selected and planned_slots is not None) else None
    confidence_span = _span(paired_rows if selected else [r for r in download_rows if _attempt(r)])
    comps = _components(selected, by_site, download, selected_pct,
                        longest if compared else None, factor)
    present = sum(c["weight"] for c in comps if c["available"])
    total_weight = sum(c["weight"] for c in comps)
    available_ratio = present/total_weight if total_weight else 0
    for c in comps:
        c["effective_weight"] = _round(100*c["weight"]/present) if present and c["available"] else None
        c["contribution"] = _round(c["weight"]*c["value"]/present) if present and c["available"] else None
    # A known traffic multiplier by itself is not a network measurement.
    has_data = bool(website_rows) if selected else download["attempts"] > 0
    raw_score = (sum(c["weight"]*c["value"] for c in comps if c["available"])/present
                 if has_data and present else None)
    sample_goal = SAMPLE_THRESHOLD if selected else 3
    sample_strength = min(1, evidence/sample_goal)
    span_strength = min(1, confidence_span/SPAN_THRESHOLD_HOURS) if selected else 1.0
    eligible_strength = (coverage or 0)/100
    schedule_strength = (planned_coverage if planned_coverage is not None else
                         observed_coverage if observed_coverage is not None else coverage or 0)/100
    confidence = available_ratio * sample_strength * span_strength * eligible_strength * schedule_strength
    confidence = min(1.0, max(0.0, confidence))
    score = raw_score*(.70+.30*confidence) if raw_score is not None else None
    provisional = (not has_data or evidence < sample_goal or
                   (bool(selected) and confidence_span < SPAN_THRESHOLD_HOURS) or
                   coverage is None or coverage < 80 or
                   (observed_coverage is not None and observed_coverage < 80) or
                   (planned_coverage is not None and planned_coverage < 80))
    result = {
        "id": node_id, "node": name, "name": name, "factor": factor,
        "selected_sites": list(selected), "rounds": compared if selected else None,
        "selected_ok": successes if selected else None,
        "selected_success_pct": selected_pct,
        "both_ok": successes if len(selected) == 2 else None,
        "both_pct": selected_pct if len(selected) == 2 else None,
        "failure_pct": _pct(compared-successes, compared) if selected else None,
        "https_failure_pct": _pct(compared-successes, compared) if selected else None,
        "max_failure_streak": longest if compared else None,
        "latest_failure_streak": latest if compared else None,
        "expected_rounds": expected, "planned_slots": planned_slots, "observed_slots": observed,
        "coverage_pct": coverage, "observed_coverage_pct": observed_coverage,
        "planned_coverage_pct": planned_coverage, "sample_hours": _round(confidence_span),
        "metrics": {**by_site, "download": download, "icmp": icmp},
        "icmp_samples": icmp["samples"], "icmp_loss_pct": icmp["loss_pct"],
        "icmp_rtt_avg_ms": icmp["rtt_avg_ms"], "icmp_jitter_ms": icmp["jitter_ms"],
        "icmp_no_reply_samples": icmp["no_reply_samples"], "icmp_status_counts": icmp["status_counts"],
        "download_samples": download["samples"], "download_attempts": download["attempts"],
        "download_success_pct": download["success_pct"],
        "download_mbps_median": download["mbps_median"],
        "download_volatility_pct": download["volatility_pct"],
        "score_version": SCORE_VERSION, "score": _round(score), "raw_score": _round(raw_score),
        "confidence_pct": _round(100*confidence),
        "available_weight_pct": _round(100*available_ratio),
        "confidence_components": {"sample": _round(100*sample_strength), "span": _round(100*span_strength),
                                  "eligible_coverage": _round(100*eligible_strength),
                                  "schedule_coverage": _round(100*schedule_strength),
                                  "available_weight": _round(100*available_ratio)},
        "score_components": comps, "provisional": provisional,
        "status": "no_data" if not has_data else "provisional" if provisional else "ranked",
        "notes": list(SCORE_NOTES),
    }
    for site in SITES:
        data = by_site[site]
        result[site+"_pct"] = data["success_pct"] if data else None
        result[site+"_attempts"] = data["attempts"] if data else None
        result[site+"_failure_pct"] = data["failure_pct"] if data else None
        for stat in ("p50", "p95", "p99", "jitter"):
            result[site+"_"+stat+"_ms"] = data["total"][stat] if data else None
            for field in ("connect", "ttfb", "body"):
                result[site+"_"+field+"_"+stat+"_ms"] = data[field][stat] if data else None
    if full:
        # No node endpoint or credential columns; names are joined by API.
        eligible_keys = {(r["round_id"], r["site"]) for r in website_rows+download_rows if _attempt(r)}
        result["samples"] = sorted(
            [{**r, "included_in_score": (r["round_id"], r["site"]) in eligible_keys} for r in raw],
            key=lambda r: (r.get("stamp") or "", r["round_id"], r["site"]))
        result["slots"] = list(snap["slots"])
        result["endpoint_probes"] = sorted(endpoint_rows, key=lambda r: (r.get("stamp") or "", r["round_id"]))
    return result


def rank(db_path: Path, nodes: list[dict], planned_slots: int | None = None,
         sites: Iterable[str] | None = None) -> list[dict]:
    """Return quality rows, best first. Read one consistent SQLite snapshot."""
    selected = _options(planned_slots, sites)
    snap = _snapshot(db_path)
    ids = set()
    output = []
    for node in nodes:
        identity = node["id"]
        if not isinstance(identity, str) or not identity or identity in ids:
            raise ValueError("Each node must have a distinct string id")
        ids.add(identity)
        name = node.get("name") or identity
        output.append(_summarize(snap, identity, str(name), node.get("factor"),
                                 planned_slots, selected))
    return sorted(output, key=lambda r: (r["score"] is None,
                                        -(r["score"] or 0),
                                        -(r["selected_success_pct"] or 0),
                                        r["max_failure_streak"] if r["max_failure_streak"] is not None else math.inf,
                                        r["id"]))


def detail(db_path: Path, node_id: str, planned_slots: int | None = None,
           sites: Iterable[str] | None = None, node_meta: dict | None = None) -> dict:
    """Return the same metrics plus timeline and measurements for a node."""
    selected = _options(planned_slots, sites)
    if not isinstance(node_id, str) or not node_id:
        raise ValueError("node_id must be a nonempty string")
    node_meta = node_meta or {}
    if node_meta.get("id", node_id) != node_id:
        raise ValueError("node_meta ID does not match node_id")
    return _summarize(_snapshot(db_path), node_id, str(node_meta.get("name") or node_id),
                      node_meta.get("factor"), planned_slots, selected, full=True)


def icmp_probe(ip, interface, count=3):
    """Opt-in direct server-path ICMP (never a proxy end-to-end measurement).

    No DNS resolution, no shell, explicit device binding, at most five packets.
    Unsupported/permitted/timeout/zero-reply outcomes remain distinct.
    """
    if not isinstance(ip, str) or "%" in ip:
        raise ValueError("ip must be a literal numeric address")
    try:
        address = ipaddress.ip_address(ip)
    except ValueError as exc:
        raise ValueError("ip must be a literal numeric address") from exc
    if address.is_unspecified or address.is_multicast:
        raise ValueError("ip must be a unicast address")
    if not isinstance(interface, str) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,14}", interface):
        raise ValueError("an explicit Linux interface name is required")
    if not isinstance(count, int) or isinstance(count, bool) or not 1 <= count <= 5:
        raise ValueError("count must be an integer from 1 to 5")
    result = dict(kind="icmp_direct_server", status="unsupported", requested=count,
                  tx=None, rx=None, loss_pct=None, rtt_avg_ms=None, rtt_jitter_ms=None)
    cmd = ["ping", "-n", "-4" if address.version == 4 else "-6", "-I", interface,
           "-c", str(count), "-W", "1", "-w", str(count+2), str(address)]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=count+4,
                              env={**os.environ, "LC_ALL": "C"}, check=False)
    except FileNotFoundError:
        return result
    except PermissionError:
        return {**result, "status": "permission_denied"}
    except subprocess.TimeoutExpired:
        return {**result, "status": "timeout"}
    except OSError:
        return {**result, "status": "error"}
    output = (proc.stdout or "") + "\n" + (proc.stderr or "")
    lowered = output.lower()
    if any(x in lowered for x in ("operation not permitted", "permission denied",
                                  "must be root", "cap_net_raw")):
        return {**result, "status": "permission_denied"}
    if any(x in lowered for x in ("invalid option", "unrecognized option", "usage:")):
        return result
    if any(x in lowered for x in ("no such device", "unknown iface", "unknown interface")):
        return {**result, "status": "interface_unavailable"}
    counts = re.search(r"(\d+) packets transmitted,\s*(\d+) (?:packets )?received", output)
    if not counts:
        return {**result, "status": "error"}
    sent, received = map(int, counts.groups())
    if not sent or sent > count or received > sent:
        return {**result, "status": "error"}
    result.update(tx=sent, rx=received, loss_pct=_pct(sent-received, sent),
                  status="no_reply" if received == 0 else "ok")
    rtts = re.search(r"(?:rtt|round-trip).*?=\s*([\d.]+)/([\d.]+)/([\d.]+)(?:/([\d.]+))?\s*ms", output)
    if rtts and received:
        result["rtt_avg_ms"] = _finite(rtts.group(2))
        result["rtt_jitter_ms"] = _finite(rtts.group(4))
    return result
