"""Summarize Raft fault-matrix runs and plot MPTCP vs TCP.

usage: python analysis/analyze.py [RESULTS_DIR]   (default: results)

Reads RESULTS_DIR/<config>/rep<N>/{logs.jsonl,meta.json} and writes
RESULTS_DIR/runs.csv (one row per run), RESULTS_DIR/summary.csv (one row per
configuration, medians over repeats) and RESULTS_DIR/plots/*.png.

Times come from the "mono" (CLOCK_MONOTONIC) stamps, never the wall clock,
which is stepped on this host. All metrics use the window from fault start to run end (fault + recovery):
  elections       election_timeout events (any node)
  leader_changes  "leader" events (a node winning an election)
  leaderless_ms   time with no current leader: no node in the leader role, or
                  only stale leaders (an equal-or-higher-term leader was elected
                  since). A cut-off follower that keeps raising its own term
                  does not count as leaderless, because the others still commit.
  max_gap_ms      longest interval without any commit (unavailability seen by
                  clients; a stale leader counts as a leader but commits nothing)
  p50_ms/p99_ms   commit latency (submit -> commit on the leader) of writes
                  submitted in the window
  recovery_ms     fault end -> commit of the first write submitted after it
  failed          writes whose log index was taken by another leader's entry
"""

import csv
import json
import os
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timezone

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402


def ts(s):
    """RFC3339 with nanoseconds -> epoch seconds (float)."""
    s = s.rstrip("Z")
    if "." in s:
        head, frac = s.split(".", 1)
        frac = (frac + "000000")[:6]
        s = f"{head}.{frac}"
    else:
        s += ".000000"
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=timezone.utc).timestamp()


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    k = min(len(xs) - 1, max(0, round(p / 100 * (len(xs) - 1))))
    return xs[k]


def analyze_run(d):
    with open(os.path.join(d, "meta.json")) as f:
        meta = json.load(f)
    events = []
    with open(os.path.join(d, "logs.jsonl")) as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            if "mono" in e:  # CLOCK_MONOTONIC; the wall clock is stepped
                e["t"] = e["mono"]
                events.append(e)
    events.sort(key=lambda e: e["t"])

    w0, w1 = meta["fault_start_mono"], meta["run_end_mono"]
    fault_end = meta["fault_end_mono"]
    in_win = [e for e in events if w0 <= e["t"] <= w1]

    elections = sum(1 for e in in_win if e["msg"] == "election_timeout")
    leader_changes = sum(1 for e in in_win if e["msg"] == "leader")

    # Leaderless time: replay role changes over the whole run.
    role = {}  # node -> (role, term)
    top_leader_term = 0
    leaderless = 0.0
    last_t = w0

    def has_leader():
        return any(r == "leader" and t >= top_leader_term for r, t in role.values())

    for e in events:
        if e["t"] > w1:
            break
        if e["t"] > w0:
            start = max(last_t, w0)
            if e["t"] > start and not has_leader():
                leaderless += e["t"] - start
            last_t = e["t"]
        if e["msg"] == "state":
            role[e["node"]] = (e["role"], e["term"])
            if e["role"] == "leader":
                top_leader_term = max(top_leader_term, e["term"])
    if last_t < w1 and not has_leader():
        leaderless += w1 - max(last_t, w0)

    commits = [e for e in events if e["msg"] == "commit"]
    commit_times = [e["t"] for e in commits if w0 <= e["t"] <= w1]
    # Gaps between commits, including from the window edges.
    edges = [w0] + commit_times + [w1]
    max_gap = max(b - a for a, b in zip(edges, edges[1:]))

    lat = [e["latency_ms"] for e in commits if w0 <= e["submitted_mono"] <= w1]
    after = [e for e in commits if e["submitted_mono"] >= fault_end]
    recovery = (min(after, key=lambda e: e["t"])["t"] - fault_end) * 1000 if after else None
    failed = sum(1 for e in events if e["msg"] == "write_failed" and w0 <= e["submitted_mono"] <= w1)
    baseline = [e["latency_ms"] for e in commits if e["submitted_mono"] < w0]
    redials = sum(1 for e in in_win if e["msg"] == "redial")

    return {
        "config": os.path.basename(os.path.dirname(d)),
        "transport": meta["transport"],
        "timeout": meta["timeout"],
        "fault": meta["fault"],
        "target": meta["target"],
        "rep": meta["rep"],
        "elections": elections,
        "leader_changes": leader_changes,
        "leaderless_ms": round(leaderless * 1000, 1),
        "max_gap_ms": round(max_gap * 1000, 1),
        "p50_ms": pct(lat, 50),
        "p99_ms": pct(lat, 99),
        "commits": len(lat),
        "failed": failed,
        "recovery_ms": round(recovery, 1) if recovery is not None else None,
        "baseline_p50_ms": pct(baseline, 50),
        "redials": redials,
    }


METRICS = ["elections", "leader_changes", "leaderless_ms", "max_gap_ms",
           "p50_ms", "p99_ms", "commits", "failed", "recovery_ms", "redials"]
TIMEOUTS = ["150-300", "500-1000", "1000-2000"]
FAULTS = ["delay", "loss", "blackhole", "linkdown", "partition"]
TARGETS = ["leader", "follower"]
TRANSPORTS = ["mptcp", "tcp"]
COLORS = {"mptcp": "#2a6fdb", "tcp": "#e0771b"}


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def plot(summary, runs, metric, ylabel, path, log=False):
    fig, axes = plt.subplots(1, 3, figsize=(16, 4.6), sharey=True)
    groups = [(f, t) for f in FAULTS for t in TARGETS]
    width = 0.38
    for ax, to in zip(axes, TIMEOUTS):
        for k, tr in enumerate(TRANSPORTS):
            xs, ys, lo, hi = [], [], [], []
            for g, (f, t) in enumerate(groups):
                vals = [r[metric] for r in runs
                        if (r["transport"], r["timeout"], r["fault"], r["target"]) == (tr, to, f, t)
                        and r[metric] is not None]
                if not vals:
                    continue
                m = statistics.median(vals)
                xs.append(g + (k - 0.5) * width)
                ys.append(m)
                lo.append(m - min(vals))
                hi.append(max(vals) - m)
            ax.bar(xs, ys, width, yerr=[lo, hi], capsize=2, label=tr.upper(),
                   color=COLORS[tr], error_kw={"elinewidth": 0.8})
        ax.set_title(f"election timeout {to} ms")
        ax.set_xticks(range(len(groups)))
        ax.set_xticklabels([f"{f}\n{t}" for f, t in groups], fontsize=7)
        ax.grid(axis="y", alpha=0.3)
        if log:
            ax.set_yscale("symlog", linthresh=10)
    axes[0].set_ylabel(ylabel)
    axes[0].legend(handles=[Patch(color=COLORS[tr], label=tr.upper()) for tr in TRANSPORTS])
    reps = max(r["rep"] for r in runs)
    note = "one run per configuration" if reps == 1 else f"median of {reps} repeats; whiskers show min-max"
    fig.suptitle(f"{ylabel} ({note})")
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "results"
    runs = []
    for cfg in sorted(os.listdir(root)):
        cdir = os.path.join(root, cfg)
        if not os.path.isdir(cdir) or cfg == "plots":
            continue
        for rep in sorted(os.listdir(cdir)):
            d = os.path.join(cdir, rep)
            if os.path.exists(os.path.join(d, "meta.json")):
                runs.append(analyze_run(d))
    if not runs:
        sys.exit(f"no runs under {root}")

    keys = list(runs[0].keys())
    with open(os.path.join(root, "runs.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(runs)

    by_cfg = defaultdict(list)
    for r in runs:
        by_cfg[(r["transport"], r["timeout"], r["fault"], r["target"])].append(r)
    summary = []
    for (tr, to, fa, ta), rs in sorted(by_cfg.items()):
        row = {"transport": tr, "timeout": to, "fault": fa, "target": ta, "reps": len(rs)}
        for m in METRICS:
            row[m] = med([r[m] for r in rs])
        summary.append(row)
    with open(os.path.join(root, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0].keys()))
        w.writeheader()
        w.writerows(summary)

    pdir = os.path.join(root, "plots")
    os.makedirs(pdir, exist_ok=True)
    plot(summary, runs, "elections", "elections", os.path.join(pdir, "elections.png"))
    plot(summary, runs, "leader_changes", "leader changes", os.path.join(pdir, "leader_changes.png"))
    plot(summary, runs, "leaderless_ms", "leaderless time (ms)", os.path.join(pdir, "leaderless.png"), log=True)
    plot(summary, runs, "max_gap_ms", "longest commit gap (ms)", os.path.join(pdir, "max_commit_gap.png"), log=True)
    plot(summary, runs, "p50_ms", "commit latency p50 (ms)", os.path.join(pdir, "latency_p50.png"), log=True)
    plot(summary, runs, "p99_ms", "commit latency p99 (ms)", os.path.join(pdir, "latency_p99.png"), log=True)
    plot(summary, runs, "recovery_ms", "recovery time after fault (ms)", os.path.join(pdir, "recovery.png"), log=True)
    print(f"{len(runs)} runs, {len(summary)} configurations -> {root}/runs.csv, summary.csv, plots/")


if __name__ == "__main__":
    main()
