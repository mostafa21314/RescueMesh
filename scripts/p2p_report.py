#!/usr/bin/env python3
"""Tables and figures for the P2P study (docs/p2p.md).

Reads experiments/p2p/<experiment>.csv (one row per run, written by
`p2pbench`), groups runs into cells, and writes:
  experiments/p2p/summary.md   mean ± 95 % CI (Student t) per cell and metric
  docs/img/p2p/<name>.png      one figure per experiment

    python3 scripts/p2p_report.py [--data experiments/p2p] [--img docs/img/p2p]
"""
import argparse
import csv
import math
import os
from collections import OrderedDict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

T95 = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
       2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086]

# experiment: (title, varied parameter, its label, metrics to tabulate, figures)
# A figure is (metric, y label, log scale?).
EXPERIMENTS = OrderedDict([
    ("transport", ("P1 transport: rr sessions vs bare datagrams", "loss", "loss",
                   ["delivery_ratio", "lat_p50_ms", "lat_p99_ms", "done_p99_ms",
                    "datagrams_per_delivered", "bytes_per_delivered", "attempts_per_msg", "cpu_pct"],
                   [("lat_p99_ms", "one-way p99 latency (ms)", True),
                    ("datagrams_per_delivered", "datagrams per delivered message", False)])),
    ("sessions", ("P2 session lifetime (rr transport, 64 peers)", "contacts", "contacts per peer",
                  ["lat_p50_ms", "done_p50_ms", "done_p99_ms", "connects_per_msg",
                   "peak_sessions_per_peer", "evictions", "open_fds", "cpu_pct"],
                  [("done_p50_ms", "send completion p50 (ms)", False),
                   ("peak_sessions_per_peer", "peak open sessions per peer", False)])),
    ("ack", ("P3 acknowledgements (datagrams, 16 peers)", "loss", "loss",
             ["delivery_ratio", "ack_ratio", "lat_p99_ms", "done_p99_ms",
              "datagrams_per_delivered", "ack_msgs_per_delivered", "attempts_per_msg"],
             [("delivery_ratio", "delivered / sent", False),
              ("datagrams_per_delivered", "datagrams per delivered message", False)])),
    ("ack-burst", ("P3 acknowledgements, one contact at 100 msg/s (datagrams, 16 peers)", "loss", "loss",
                   ["delivery_ratio", "lat_p99_ms", "done_p50_ms", "done_p99_ms",
                    "datagrams_per_delivered", "ack_msgs_per_delivered", "cpu_pct"],
                   [("ack_msgs_per_delivered", "ack datagrams per delivered message", False)])),
    ("resolve", ("P4 endpoint resolution under churn (16 peers)", "churn_per_s", "peer restarts per second",
                 ["delivery_ratio", "done_p50_ms", "done_p99_ms", "lookups_per_msg",
                  "cloud_lookups", "relookups"],
                 [("done_p99_ms", "send completion p99 (ms)", True),
                  ("lookups_per_msg", "directory lookups per message", False),
                  ("delivery_ratio", "delivered / sent", False)])),
    ("identity", ("P5 identity check with reused endpoints (16 peers)", "churn_per_s",
                  "restarts per second (old endpoint handed to another peer)",
                  ["delivery_ratio", "misdelivered", "refused_wrong_peer", "relookups", "done_p99_ms"],
                  [("misdelivered", "messages accepted by the wrong user", False)])),
    ("fallback", ("P6 fallback when the direct path fails (16 peers)", "firewalled",
                  "fraction of peers reachable from the cloud only",
                  ["delivery_ratio", "done_p50_ms", "done_p99_ms", "relayed",
                   "cloud_forward_bytes", "net_blocked"],
                  [("delivery_ratio", "delivered / sent", False),
                   ("cloud_forward_bytes", "bytes the cloud carried", False)])),
    ("sockets", ("P7 own socket per user vs one shared socket (no relays)", "peers", "users per process",
                 ["open_fds", "cpu_pct", "lat_p50_ms", "lat_p99_ms", "delivery_ratio"],
                 [("open_fds", "open file descriptors", False),
                  ("cpu_pct", "CPU (% of one core)", False)])),
])


def num(x):
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def ci(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return None, None, 0
    m = sum(xs) / len(xs)
    if len(xs) < 2:
        return m, 0.0, len(xs)
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))
    t = T95[min(len(xs) - 2, len(T95) - 1)]
    return m, t * sd / math.sqrt(len(xs)), len(xs)


def fmt(m, h):
    if m is None:
        return "–"
    digits = 0 if abs(m) >= 100 else (2 if abs(m) >= 1 else 3)
    return f"{m:.{digits}f} ± {h:.{digits}f}"


def cells(rows, param):
    """(variant, extra keys, param value) → runs, in first-seen order."""
    out = OrderedDict()
    for r in rows:
        extra = f"peers={r['peers']}" if r["experiment"] == "transport" else ""
        key = (r["variant"], extra, float(r[param]))
        out.setdefault(key, []).append(r)
    return OrderedDict(sorted(out.items(), key=lambda kv: (facet_key(kv[0][1]), kv[0][0], kv[0][2])))


def facet_key(facet):
    return float(facet.split("=")[1]) if facet else 0.0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="experiments/p2p")
    ap.add_argument("--img", default="docs/img/p2p")
    args = ap.parse_args()
    os.makedirs(args.img, exist_ok=True)
    md = ["# P2P study: summary", "",
          "Generated by `scripts/p2p_report.py` from the CSVs in this folder (one row per run, "
          "written by `target/release/p2pbench`). Cells: mean ± 95 % confidence interval "
          "(Student t) over the repetitions. Latencies in ms; `lat` is one-way delivery "
          "(first transmission → receiver), `done` is the sender's `send` call until it was "
          "acknowledged (directory lookups and retries included). Method and analysis: "
          "[docs/p2p.md](../../docs/p2p.md).", ""]
    for exp, (title, param, plabel, metrics, figures) in EXPERIMENTS.items():
        path = os.path.join(args.data, f"{exp}.csv")
        if not os.path.exists(path):
            continue
        rows = list(csv.DictReader(open(path)))
        if not rows:
            continue
        groups = cells(rows, param)
        incomplete = sum(r.get("completed") == "false" for r in rows)
        md += [f"## {title}", "",
               f"{len(rows)} runs; {rows[0]['peers'] if param != 'peers' and exp != 'transport' else 'see table:'} peers, "
               f"{float(rows[0]['rate_per_peer']):g} msg/s per peer, {rows[0]['delay_ms']} ms link delay. "
               f"Runs that hit the time limit: {incomplete}.", ""]
        head = ["variant"] + (["peers"] if exp == "transport" else []) + [plabel, "n"] + metrics
        md.append("| " + " | ".join(head) + " |")
        md.append("|" + "---|" * len(head))
        for (variant, extra, pval), runs in groups.items():
            line = [variant] + ([extra.split("=")[1]] if extra else []) + [f"{pval:g}", str(len(runs))]
            for m in metrics:
                mean, half, _ = ci([num(r.get(m)) for r in runs])
                line.append(fmt(mean, half))
            md.append("| " + " | ".join(line) + " |")
        md.append("")
        for metric, ylabel, log in figures:
            facets = sorted({k[1] for k in groups}, key=facet_key)
            fig, axes = plt.subplots(1, len(facets), figsize=(4.2 * len(facets), 3.4), squeeze=False)
            for ax, facet in zip(axes[0], facets):
                for variant in OrderedDict((k[0], 1) for k in groups if k[1] == facet):
                    pts = [(k[2], ci([num(r.get(metric)) for r in v])) for k, v in groups.items()
                           if k[0] == variant and k[1] == facet]
                    pts = [(x, c) for x, c in pts if c[0] is not None]
                    if not pts:
                        continue
                    ax.errorbar([x for x, _ in pts], [c[0] for _, c in pts],
                                yerr=[c[1] for _, c in pts], marker="o", capsize=3, label=variant)
                ax.set_xlabel(plabel)
                ax.set_ylabel(ylabel)
                if log:
                    ax.set_yscale("log")
                if facet:
                    ax.set_title(facet.replace("=", " = "))
                ax.grid(alpha=0.3)
                ax.legend(fontsize=8)
            fig.suptitle(title, fontsize=10)
            fig.tight_layout()
            name = f"{exp}_{metric}.png"
            fig.savefig(os.path.join(args.img, name), dpi=130)
            plt.close(fig)
            md.append(f"![{ylabel}](../../{args.img}/{name})")
            md.append("")
    out = os.path.join(args.data, "summary.md")
    open(out, "w").write("\n".join(md))
    print("wrote", out)


if __name__ == "__main__":
    main()
