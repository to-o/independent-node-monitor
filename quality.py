"""Read-only HTTPS quality aggregation, transparent scoring and opt-in ICMP.

No proxy configuration or remote credentials are needed. The SQLite database
belongs to one campaign/task; only measurement metadata is read.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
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
SCORE_VERSION = 2
RANK_COLUMNS = ("id","name","factor","score_version","status","provisional","score","raw_score",
                "rounds","scored_rounds","selected_ok","selected_success_pct","score_eligible_success_pct","fast_success_pct","fast_threshold_ms",
                "worst_site_p95_ms","max_failure_streak","latest_failure_streak","expected_rounds",
                "elapsed_slots","observed_slots","planned_slots","sample_hours","planned_coverage_pct",
                "observed_coverage_pct","elapsed_coverage_pct","schedule_progress_pct","coverage_pct",
                "google_pct","google_attempts","google_p50_ms","google_p95_ms","google_p99_ms",
                "openai_pct","openai_attempts","openai_p50_ms","openai_p95_ms","openai_p99_ms",
                "download_samples","download_attempts","download_success_pct","download_mbps_median",
                "download_volatility_pct","icmp_samples","icmp_measured_samples","icmp_no_reply_samples",
                "icmp_tx","icmp_rx","icmp_loss_pct","icmp_rtt_avg_ms","icmp_jitter_ms")
FAST_THRESHOLD_MS = 2000
SAMPLE_THRESHOLD = 20
SPAN_THRESHOLD_HOURS = 12.0
COVERAGE_THRESHOLD_PCT = 90
LOCAL_TIMEZONE = timezone(timedelta(hours=8))
SCORE_NOTES = (
    "稳定分 = 同轮全部目标成功率 × 70% + 同轮全部目标成功且各自在阈值内完成的比例 × 30%。",
    "无实际可评分轮次时不评分；缺测不算失败，证据充分度和进度不影响分数。",
    "同轮全部目标必须实际测试；成功而缺少有效耗时的旧记录仅供可达率参考，不计入稳定分。",
    "HTTPS 失败率不是 ICMP 丢包率；HTTP 拒绝、限流与网络超时分开记录。",
    "ICMP 仅为节点入口直连未回包率，零回复可能由禁 ping 导致，不计入业务分。",
    "P95/P99 为成功样本的最近秩估计；少于20/100个样本仅供参考，P95-P50为耗时波动而非IP层抖动。",
    "下载吞吐、下载波动和流量倍率单列；不足3次有效测速不判断波动。",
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
        "p95_reliable": len(clean) >= 20, "p99_reliable": len(clean) >= 100,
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
                    download_slots=[], slots=[], valid_ids=set(), endpoint_probes={},
                    local_baseline=[], node_dns={})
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
        # Whitelist safe diagnostics, including optional new schema for older DBs.
        local_baseline = _rows(conn, "local_baseline", ("round_id", "status"),
                               ("stamp", "signal_pct", "rssi_dbm", "link_rate_mbps", "channel",
                                "gateway_status", "gateway_tx", "gateway_rx", "gateway_loss_pct",
                                "gateway_rtt_ms", "gateway_jitter_ms", "dns_status", "dns_ms"))
        node_dns = _rows(conn, "node_dns", ("round_id", "node", "status"),
                         ("stamp", "dns_ms", "attempts", "address_count"))
    for sl in slots:
        sl["kind"] = "sites"
    for sl in download_slots:
        sl["kind"] = "download"
    all_slots = slots + download_slots
    slot_by_round = {s["round_id"]: s for s in all_slots if s["round_id"] is not None}
    slot_by_kind = {(s["kind"], s["slot"]): s for s in all_slots}
    for r in rounds:
        sl = slot_by_round.get(r["id"])
        if r.get("kind") is None:
            r["kind"] = sl["kind"] if sl and sl["kind"] == "download" else "legacy"
        if r.get("slot") is None and sl:
            r["slot"] = sl["slot"]
        kind = "sites" if r["kind"] in SITE_KINDS else r["kind"]
        # Explicit terminal slot state is authoritative for all retries of that
        # slot, not just for whichever round ID was last linked to it.
        if r.get("slot") is not None:
            sl = slot_by_kind.get((kind, r["slot"]), sl)
        r["slot_status"] = sl["status"] if sl else None
        r["valid"] = (r["status"] == "complete" and
                      r["slot_status"] not in SLOT_INVALID and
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
    endpoint_downloads = {}
    for r in rounds:
        if r["kind"] != "download":
            continue
        endpoint_valid = (r["id"] in valid_ids or
                          ((r["status"] == "budget_exhausted" or
                            (r["status"] == "complete" and r["slot_status"] == "budget_exhausted")) and
                           r["slot_status"] not in (SLOT_INVALID - {"budget_exhausted"})))
        if not endpoint_valid:
            continue
        key = ("slot", r["slot"]) if r["slot"] is not None else ("round", r["id"])
        prior = endpoint_downloads.get(key)
        if prior is None or r["id"] > prior["id"]:
            endpoint_downloads[key] = r
    endpoint_ids = {r["id"] for r in chosen.values() if r["kind"] in SITE_KINDS} | {
        r["id"] for r in endpoint_downloads.values()}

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
    dns_by_node = defaultdict(list)
    for row in node_dns:
        row["valid_round"] = row["round_id"] in valid_ids
        dns_by_node[row.pop("node")].append(row)
    for row in local_baseline:
        row["valid_round"] = row["round_id"] in valid_ids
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
                slots=timeline, valid_ids=valid_ids, endpoint_probes=dict(endpoint_by_node),
                local_baseline=local_baseline, node_dns=dict(dns_by_node))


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
        # Legacy ttfb is measured when response headers have been read, not first byte.
        "ttfb": _distribution(r["ttfb"] for r in success),
        "header": _distribution(r["ttfb"] for r in success),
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
    if len(speed) >= 3:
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
        "stability_evaluable": len(speed) >= 3,
        "state": ("not_measured" if not attempts else "no_success" if not successful else
                  "no_speed_data" if not speed else "reference" if len(speed) < 3 else "measured"),
        "status_counts": dict(sorted(Counter(r["status"] for r in rows).items())),
        "bytes": int(sum(_finite(r["bytes"]) or 0 for r in attempts)),
    }


def _icmp_metrics(rows):
    valid = [r for r in rows if r["valid_round"]]
    measured = []
    for row in valid:
        tx = _finite(row.get("tx"), positive=True)
        rx = _finite(row.get("rx"))
        if (row["status"] in ("ok", "no_reply") and tx is not None and rx is not None
                and tx.is_integer() and rx.is_integer() and rx <= tx):
            measured.append((row, tx, rx))
    replied = [entry for entry in measured if entry[2] > 0]
    sent = sum(tx for _, tx, _ in measured)
    received = sum(rx for _, _, rx in measured)
    avg_values = [(x, rx) for row, _, rx in replied
                  if (x := _finite(row.get("rtt_avg_ms"))) is not None]
    jitters = [x for row, _, _ in replied
               if (x := _finite(row.get("rtt_jitter_ms"))) is not None]
    avg = sum(x*rx for x, rx in avg_values)/sum(rx for _, rx in avg_values) if avg_values else None
    all_no_reply = bool(measured) and received == 0
    return {
        "kind": "icmp_direct_server", "probes": len(valid), "samples": len(replied),
        "measured_samples": len(measured), "all_no_reply": all_no_reply,
        "tx": int(sent) if measured else None, "rx": int(received) if measured else None,
        "loss_pct": _pct(sent-received, sent),
        "rtt_avg_ms": _round(avg), "jitter_ms": _round(statistics.median(jitters)) if jitters else None,
        "no_reply_samples": sum(r["status"] == "no_reply" for r in valid),
        "status_counts": dict(sorted(Counter(r["status"] for r in valid).items())),
        "note": ("全部已发送的 ICMP 均无回包，可能禁 ping 或路径故障。" if all_no_reply else "") +
                "按有明确收发包数的有效探测统计未回包比例；无回复、未支持均不扣业务分。",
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


def _components(selected, score_successes, fast_successes, scored_rounds, download):
    if selected:
        label = "双站" if len(selected) == 2 else selected[0].title()
        key = "dual_reliability" if len(selected) == 2 else selected[0]+"_reliability"
        specs = [(key, label+"成功率", 70, score_successes, "可评分轮次中全部目标通过"),
                 ("fast_success", "阈值内完成率", 30, fast_successes,
                  f"可评分轮次中全部目标通过且各自总耗时 ≤ {FAST_THRESHOLD_MS}ms")]
        denominator = scored_rounds
    else:
        specs = [("download_reliability", "下载成功率", 100, download["ok"], "下载任务独立评分：完整下载次数 / 实际下载次数")]
        denominator = download["attempts"]
    result = []
    for key, label, weight, count, explanation in specs:
        value = _pct(count, denominator)
        weighted = _round(weight*count/denominator) if denominator else None
        result.append(dict(key=key, label=label, weight=weight, value=value,
                           available=value is not None, weighted=weighted,
                           effective_weight=weight if denominator else None,
                           contribution=weighted, explanation=explanation))
    return result


def _terminal_slot_count(slots, rounds):
    # A completed round is durable even if its supervisor is still transitioning
    # the associated slot from running to complete. Future or active slots do not
    # dilute the evidence from completed observations.
    ignored = {"running", "pending", "reserved", "not_attempted"}
    finished = {s["slot"] for s in slots if s["status"] not in ignored}
    finished.update(r["slot"] if r["slot"] is not None else r["id"] for r in rounds)
    return len(finished)


def elapsed_slot_count(campaign, now):
    """Scheduled window boundaries passed, using caller's corrected UTC clock.

    Callers should use the actual finished timestamp for stopped campaigns or
    fall back to DB-recorded slots when that timestamp is unavailable. Completed
    rounds in the current window are added by _summarize; future ones are not.
    """
    if not isinstance(campaign, dict):
        return None
    now = _finite(now)
    anchor = _finite(campaign.get("anchor_utc_epoch"))
    deadline = _finite(campaign.get("deadline_utc_epoch"))
    interval = _finite(campaign.get("interval_seconds"), positive=True)
    planned = _finite(campaign.get("planned_slots"))
    if None in (now, anchor, deadline, interval, planned) or deadline <= anchor:
        return None
    if now >= deadline:
        return int(planned)
    return min(int(planned), max(0, int((now-anchor)//interval)))


def _dns_metrics(rows):
    valid = [r for r in rows if r["valid_round"]]
    # Only an explicit attempted DNS query belongs in the denominator. Literal
    # addresses, unsupported resolution, and skipped checks do not.
    attempts = [r for r in valid if (_finite(r.get("attempts")) or 0) > 0]
    ok = [r for r in attempts if r["status"] == "ok"]
    return dict(observations=len(valid), attempts=len(attempts), ok=len(ok),
                success_pct=_pct(len(ok), len(attempts)),
                status_counts=dict(sorted(Counter(r["status"] for r in valid).items())),
                latency=_distribution(r["dns_ms"] for r in ok))


def _hour_stats(bins):
    result = []
    for hour, b in enumerate(bins):
        result.append(dict(hour=hour, rounds=b["rounds"], ok=b["ok"],
                           scored_rounds=b["scored_rounds"], fast_ok=b["fast_ok"],
                           success_pct=_pct(b["ok"], b["rounds"]),
                           fast_success_pct=_pct(b["fast_ok"], b["scored_rounds"])))
    return result


def _summarize(snap, node_id, name, factor, planned_slots, selected, full=False, elapsed_slots=None):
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
    dns_rows = snap["node_dns"].get(node_id, [])
    dns = _dns_metrics(dns_rows)
    factor = _finite(factor, positive=True)
    if factor is None:
        factor = _factor_from_samples(download_rows)
    per_round = defaultdict(dict)
    for row in website_rows:
        per_round[row["round_id"]][row["site"]] = row
    compared = successes = fast_successes = scored_successes = scored_rounds = 0
    streak = longest = 0
    previous_slot = None
    latest = None
    paired_rows = []
    scored_keys = set()
    hourly = [Counter() for _ in range(24)]
    unknown_hour_rounds = 0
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
        ok = all(row["status"] == "ok" for row in rows)
        totals = [_finite(row.get("ms")) for row in rows]
        # A failed request is known to be neither successful nor timely even if
        # its duration is missing. A successful legacy row missing latency is
        # useful for availability but cannot decide the timely-success criterion.
        scored = not ok or all(ms is not None for ms in totals)
        fast = scored and ok and all(ms <= FAST_THRESHOLD_MS for ms in totals)
        if scored:
            scored_rounds += 1
            scored_successes += int(ok)
            fast_successes += int(fast)
            scored_keys.update((row["round_id"], row["site"]) for row in rows)
        if ok:
            successes += 1
            streak = 0
        else:
            streak += 1
            longest = max(streak, longest)
        latest = streak
        t = _time(r.get("start"))
        if t is None:
            t = next((x for row in rows if (x := _time(row.get("stamp"))) is not None), None)
        if t is None:
            unknown_hour_rounds += 1
        else:
            b = hourly[datetime.fromtimestamp(t, LOCAL_TIMEZONE).hour]
            b["rounds"] += 1
            b["ok"] += int(ok)
            b["scored_rounds"] += int(scored)
            b["fast_ok"] += int(fast)
    selected_pct = _pct(successes, compared) if selected else None
    observed = len({s["slot"] for s in snap["website_slots"]}) if selected else len(
        {s["slot"] for s in snap["download_slots"]})
    # Website schedule counts are independent of per-node attempts. Rotated
    # download-only jobs instead use that node's own reservations: another
    # node's allotted slot is not a missing measurement here.
    expected = len(website_rounds) if selected else len(
        {r["round_id"] for r in download_rows if _attempt(r) or r["status"] == "reserved"})
    if not selected:
        observed = max(observed, expected)
    if selected:
        elapsed = max(_terminal_slot_count(snap["website_slots"], website_rounds), elapsed_slots or 0)
        if planned_slots is not None and planned_slots >= expected:
            elapsed = min(elapsed, planned_slots)
    else:
        elapsed = None
    if selected and previous_slot is not None and (
            (elapsed is not None and elapsed > previous_slot+1) or
            any(s["slot"] > previous_slot and s["status"] in SLOT_INVALID for s in snap["website_slots"])):
        latest = None  # the latest scheduled observation is missing, not a recovery
    evidence = scored_rounds if selected else download["attempts"]
    coverage = _pct(min(evidence, expected), expected)
    observed_coverage = _pct(min(evidence, observed), observed) if selected else None
    elapsed_coverage = _pct(min(evidence, elapsed), elapsed) if selected else None
    planned_coverage = _pct(min(evidence, planned_slots), planned_slots) if (
        selected and planned_slots is not None) else None
    progress = _pct(elapsed, planned_slots) if selected and planned_slots is not None else None
    confidence_span = _span([row for row in paired_rows if (row["round_id"], row["site"]) in scored_keys]
                            if selected else [r for r in download_rows if _attempt(r)])
    comps = _components(selected, scored_successes, fast_successes, scored_rounds, download)
    has_data = evidence > 0
    score = (((70*scored_successes+30*fast_successes)/scored_rounds
              if selected else download["success_pct"]) if has_data else None)
    sample_goal = SAMPLE_THRESHOLD if selected else 3
    sample_strength = min(1, evidence/sample_goal)
    span_strength = min(1, confidence_span/SPAN_THRESHOLD_HOURS) if selected else 1.0
    eligible_strength = (coverage or 0)/100
    schedule_strength = ((elapsed_coverage or 0) if selected else (coverage or 0))/100
    # This is a descriptive sufficiency indicator, never a probability or a
    # scoring multiplier. Campaign progress intentionally does not enter it.
    confidence = min(sample_strength, span_strength, eligible_strength, schedule_strength)
    provisional = (not has_data or evidence < sample_goal or
                   (bool(selected) and confidence_span < SPAN_THRESHOLD_HOURS) or
                   coverage is None or coverage < COVERAGE_THRESHOLD_PCT or
                   (selected and (elapsed_coverage is None or elapsed_coverage < COVERAGE_THRESHOLD_PCT)))
    p95_values = [by_site[s]["total"]["p95"] for s in selected]
    worst_p95 = max(p95_values) if p95_values and all(x is not None for x in p95_values) else None
    result = {
        "id": node_id, "node": name, "name": name, "factor": factor,
        "selected_sites": list(selected), "rounds": compared if selected else None,
        "selected_ok": successes if selected else None,
        "selected_success_pct": selected_pct,
        "scored_rounds": scored_rounds if selected else download["attempts"],
        "score_eligible_success_pct": _pct(scored_successes, scored_rounds) if selected else None,
        "fast_threshold_ms": FAST_THRESHOLD_MS if selected else None,
        "fast_success_pct": _pct(fast_successes, scored_rounds) if selected else None,
        "fast_ok": fast_successes if selected else None,
        "worst_site_p95_ms": worst_p95,
        "both_ok": successes if len(selected) == 2 else None,
        "both_pct": selected_pct if len(selected) == 2 else None,
        "failure_pct": _pct(compared-successes, compared) if selected else None,
        "https_failure_pct": _pct(compared-successes, compared) if selected else None,
        "max_failure_streak": longest if compared else None,
        "latest_failure_streak": latest if compared else None,
        "expected_rounds": expected, "planned_slots": planned_slots, "observed_slots": observed,
        "elapsed_slots": elapsed, "schedule_progress_pct": progress,
        "elapsed_coverage_pct": elapsed_coverage,
        "coverage_pct": coverage, "observed_coverage_pct": observed_coverage,
        "planned_coverage_pct": planned_coverage, "sample_hours": _round(confidence_span),
        "metrics": {**by_site, "download": download, "icmp": icmp, "dns": dns},
        "icmp_samples": icmp["samples"], "icmp_measured_samples": icmp["measured_samples"],
        "icmp_tx": icmp["tx"], "icmp_rx": icmp["rx"], "icmp_all_no_reply": icmp["all_no_reply"],
        "icmp_loss_pct": icmp["loss_pct"],
        "icmp_rtt_avg_ms": icmp["rtt_avg_ms"], "icmp_jitter_ms": icmp["jitter_ms"],
        "icmp_no_reply_samples": icmp["no_reply_samples"], "icmp_status_counts": icmp["status_counts"],
        "download_samples": download["samples"], "download_attempts": download["attempts"],
        "download_success_pct": download["success_pct"],
        "download_mbps_median": download["mbps_median"],
        "download_volatility_pct": download["volatility_pct"], "download_state": download["state"],
        "score_version": SCORE_VERSION, "score": _round(score), "raw_score": _round(score),
        "evidence_level": "none" if not has_data else "provisional" if provisional else "sufficient",
        "confidence_pct": _round(100*confidence),
        "available_weight_pct": 100 if has_data else 0,
        "confidence_components": {"sample": _round(100*sample_strength), "span": _round(100*span_strength),
                                  "eligible_coverage": _round(100*eligible_strength),
                                  "schedule_coverage": _round(100*schedule_strength),
                                  "available_weight": 100 if has_data else 0},
        "score_components": comps, "provisional": provisional,
        "status": "no_data" if not has_data else "provisional" if provisional else "ranked",
        "notes": list(SCORE_NOTES),
    }
    for site in SITES:
        data = by_site[site]
        result[site+"_pct"] = data["success_pct"] if data else None
        result[site+"_attempts"] = data["attempts"] if data else None
        result[site+"_failure_pct"] = data["failure_pct"] if data else None
        result[site+"_latency_samples"] = data["total"]["count"] if data else None
        for stat in ("p50", "p95", "p99", "jitter"):
            result[site+"_"+stat+"_ms"] = data["total"][stat] if data else None
            for field in ("connect", "ttfb", "header", "body"):
                result[site+"_"+field+"_"+stat+"_ms"] = data[field][stat] if data else None
    if full:
        # Keep auxiliary/raw records without marking them as score evidence.
        if not selected:
            scored_keys.update((r["round_id"], r["site"]) for r in download_rows if _attempt(r))
        result["samples"] = sorted(
            [{**r, "included_in_score": (r["round_id"], r["site"]) in scored_keys} for r in raw],
            key=lambda r: (r.get("stamp") or "", r["round_id"], r["site"]))
        result["slots"] = list(snap["slots"])
        result["endpoint_probes"] = sorted(endpoint_rows, key=lambda r: (r.get("stamp") or "", r["round_id"]))
        result["local_baseline"] = sorted(snap["local_baseline"], key=lambda r: (r.get("stamp") or "", r["round_id"]))
        result["node_dns"] = sorted(dns_rows, key=lambda r: (r.get("stamp") or "", r["round_id"]))
        result["hourly"] = _hour_stats(hourly)
        result["unknown_hour_rounds"] = unknown_hour_rounds
        result["hourly_timezone"] = "UTC+08:00"
        failures = Counter((r["site"], r["status"]) for r in website_rows+download_rows
                           if _attempt(r) and r["status"] != "ok")
        result["failures"] = [dict(site=site, status=status, count=count)
                              for (site, status), count in sorted(failures.items())]
    return result


def _summaries(db_path, nodes, planned_slots, sites, elapsed_slots, full):
    selected = _options(planned_slots, sites)
    if elapsed_slots is not None and (isinstance(elapsed_slots, bool) or
            not isinstance(elapsed_slots, int) or elapsed_slots < 0):
        raise ValueError("elapsed_slots must be a nonnegative integer or None")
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
                                 planned_slots, selected, full=full, elapsed_slots=elapsed_slots))
    return sorted(output, key=lambda r: (r["score"] is None, r["provisional"],
                                        -(r["score"] or 0),
                                        r["max_failure_streak"] if r["max_failure_streak"] is not None else math.inf,
                                        r["worst_site_p95_ms"] if r["worst_site_p95_ms"] is not None else math.inf,
                                        -(r["download_mbps_median"] or 0) if not selected else 0,
                                        r["id"]))


def rank(db_path: Path, nodes: list[dict], planned_slots: int | None = None,
         sites: Iterable[str] | None = None, *, elapsed_slots: int | None = None) -> list[dict]:
    """Return quality rows, best first, from one read-only SQLite snapshot."""
    return _summaries(db_path, nodes, planned_slots, sites, elapsed_slots, full=False)


def details(db_path: Path, nodes: list[dict], planned_slots: int | None = None,
            sites: Iterable[str] | None = None, *, elapsed_slots: int | None = None) -> list[dict]:
    """Batch detail view for exports, sharing the same snapshot and order."""
    return _summaries(db_path, nodes, planned_slots, sites, elapsed_slots, full=True)


def detail(db_path: Path, node_id: str, planned_slots: int | None = None,
           sites: Iterable[str] | None = None, node_meta: dict | None = None,
           *, elapsed_slots: int | None = None) -> dict:
    """Return the same metrics plus timeline and measurements for a node."""
    selected = _options(planned_slots, sites)
    if elapsed_slots is not None and (isinstance(elapsed_slots, bool) or
            not isinstance(elapsed_slots, int) or elapsed_slots < 0):
        raise ValueError("elapsed_slots must be a nonnegative integer or None")
    if not isinstance(node_id, str) or not node_id:
        raise ValueError("node_id must be a nonempty string")
    node_meta = node_meta or {}
    if node_meta.get("id", node_id) != node_id:
        raise ValueError("node_meta ID does not match node_id")
    return _summarize(_snapshot(db_path), node_id, str(node_meta.get("name") or node_id),
                      node_meta.get("factor"), planned_slots, selected, full=True, elapsed_slots=elapsed_slots)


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
