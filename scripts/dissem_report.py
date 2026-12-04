#!/usr/bin/env python3
"""Tables and figures for the dissemination study (docs/dissemination.md).

Reads experiments/dissem/<experiment>.csv (one row per run, written by
`dissembench`), groups runs into cells, and writes:
  experiments/dissem/summary.md   method, mean ± 95 % CI (Student t) per cell,
                                  figures, and what the data says
  docs/img/dissem/<name>.png      the figures

    python3 scripts/dissem_report.py [--data experiments/dissem] [--img docs/img/dissem]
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

# Fixed categorical order (one colour per entity, never by rank).
PALETTE = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
COLOR = {
    "direct": PALETTE[0], "flood": PALETTE[1], "gossip": PALETTE[2], "flood-all": PALETTE[3],
    "direct/ack-per-message": PALETTE[0], "direct/ack-none": PALETTE[4],
    "gossip/ack-per-message": PALETTE[2], "gossip/ack-none": PALETTE[5],
    "flood/ack-per-message": PALETTE[1], "flood/ack-none": PALETTE[3],
    "none": PALETTE[7], "ids": PALETTE[0], "versioned": PALETTE[2],
    "fanout 2": PALETTE[0], "fanout 3": PALETTE[1], "fanout 4": PALETTE[2], "fanout 6": PALETTE[3],
}
INK, INK2 = "#191919", "#666666"
plt.rcParams.update({
    "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2,
    "axes.spines.top": False, "axes.spines.right": False, "font.size": 9,
    "legend.frameon": False, "lines.linewidth": 2, "lines.markersize": 6,
})

# experiment → (title, row keys, metrics)
EXPERIMENTS = OrderedDict([
    ("storm", ("Storm baseline: forwarding × suppression (32 users, hops 3, no loss)",
               ["forwarding", "suppression", "forward_rate"],
               ["capped", "coverage", "full_coverage", "tx_per_rumor", "dgrams_per_rumor",
                "app_dup_per_delivered", "dup_per_delivered", "origin_tx_per_rumor",
                "lat_p50_ms", "lat_p99_ms", "peak_dgrams_per_s", "cpu_pct"])),
    ("scale", ("Scale: direct vs flood vs gossip (versioned, auto hops, fanout 4, 5 % loss)",
               ["forwarding", "users"],
               ["hops_limit", "coverage", "full_coverage", "tx_per_rumor", "tx_per_delivered",
                "dgrams_per_delivered", "origin_tx_per_rumor", "busiest_peer_share", "hops_mean",
                "lat_p50_ms", "lat_p99_ms", "publish_p99_ms", "queries_per_user_s", "cpu_pct"])),
    ("loss", ("Loss: direct vs flood vs gossip × P2P per-hop acknowledgement (64 users)",
              ["forwarding", "ack", "loss"],
              ["coverage", "full_coverage", "tx_per_delivered", "dgrams_per_delivered",
               "ack_msgs_per_delivered", "dup_per_delivered", "lat_p50_ms", "lat_p99_ms",
               "publish_p99_ms"])),
    ("fanout-hops", ("Gossip fanout × hop limit (128 users, 5 % loss)",
                     ["fanout", "hops_cfg"],
                     ["hops_limit", "coverage", "full_coverage", "tx_per_delivered",
                      "dup_per_delivered", "hop_limited", "hops_mean", "lat_p50_ms",
                      "lat_p99_ms"])),
    ("suppression", ("Duplicate suppression under update bursts (gossip, 32 users, 5 % loss, 0–20 ms jitter)",
                     ["variant"],
                     ["capped", "coverage", "coverage_exact", "final_coverage", "full_coverage",
                      "stale_per_1k", "app_dup_per_delivered", "dup_per_delivered",
                      "obsolete_per_delivered", "tx_per_rumor", "dedup_entries_per_user",
                      "dedup_bytes_per_user", "lat_p99_ms"])),
    ("churn", ("Churn: subscribers offline but still in the directory (64 users, no loss)",
               ["forwarding", "offline"],
               ["coverage", "full_coverage", "tx_per_rumor", "wasted_dgrams_per_rumor",
                "forward_failed", "p2p_failed_per_rumor", "publish_p50_ms", "publish_p99_ms",
                "lat_p99_ms"])),
    ("zones", ("Zones: 4 zones, every user in 1–2 (64 users, 5 % loss, updates and acks)",
               ["forwarding"],
               ["subscribers", "coverage", "full_coverage", "nonsub_deliveries", "not_subscribed",
                "tx_per_delivered", "queries_per_rumor", "queries_per_user_s", "lat_p99_ms"])),
    ("rate", ("Forwarding rate limit under a burst (32 users, 200 rumors/s for 1 s, gossip)",
              ["forward_rate"],
              ["rumors", "coverage", "full_coverage", "tx_per_rumor", "peak_dgrams_per_s",
               "rate_limited", "lat_p50_ms", "lat_p99_ms", "cpu_pct"])),
])

DATA = {}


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
    a = max(abs(m), abs(h or 0))
    digits = 0 if a >= 100 else (1 if a >= 10 else (2 if a >= 1 else 3))
    return f"{m:.{digits}f} ± {h:.{digits}f}"


ORDER = {k: i for i, k in enumerate([
    "direct", "flood-all", "flood", "gossip",
    "none", "ids", "bloom-1024", "bloom-8192", "bloom-65536", "bloom", "versioned"])}


def sortkey(v):
    f = num(v)
    if f is not None:
        return (0, f, "")
    return (1, ORDER.get(v, len(ORDER)), v)


def cells(rows, keys):
    out = OrderedDict()
    for r in rows:
        out.setdefault(tuple(r[k] for k in keys), []).append(r)
    return OrderedDict(sorted(out.items(), key=lambda kv: [sortkey(v) for v in kv[0]]))


def pick(exp, **where):
    return [r for r in DATA.get(exp, []) if all(str(r[k]) == str(v) for k, v in where.items())]


def V(exp, metric, **where):
    """Mean of a metric over the runs matching `where` (for the narrative)."""
    return ci([num(r[metric]) for r in pick(exp, **where)])[0]


def S(exp, metric, **where):
    """'mean ± half-width' of a metric over the matching runs."""
    return fmt(*ci([num(r[metric]) for r in pick(exp, **where)])[:2])


def P(x, d=1):
    return "–" if x is None else f"{100 * x:.{d}f} %"


def F(x, d=0):
    return "–" if x is None else f"{x:,.{d}f}"


def cell_value(runs, m):
    if m == "capped":
        k = sum(r["capped"] == "true" for r in runs)
        return f"{k}/{len(runs)}"
    mean, half, _ = ci([num(r.get(m)) for r in runs])
    return fmt(mean, half)


def hops_label(v):
    return "auto" if str(v) == "0" else str(v)


def save(fig, args, name, title):
    fig.suptitle(title, fontsize=10, color=INK)
    fig.tight_layout()
    fig.savefig(os.path.join(args.img, name), dpi=130)
    plt.close(fig)
    return f"![{title}](../../{args.img}/{name})"


def lines(args, exp, x, series, panels, title, xcat=None, xlabel=None):
    """One panel per (metric, y label, log); x numeric (or categorical via xcat)."""
    rows = DATA[exp]
    fig, axes = plt.subplots(1, len(panels), figsize=(4.0 * len(panels), 3.3), squeeze=False)
    xs = sorted({r[x] for r in rows}, key=lambda v: (num(v) == 0 and xcat is not None, num(v)))
    for ax, (metric, ylabel, log) in zip(axes[0], panels):
        groups = cells(rows, [series])
        span = (len(xs) - 1) if xcat else (max(num(v) for v in xs) - min(num(v) for v in xs))
        for j, (s, srows) in enumerate(groups.items()):
            # A small horizontal offset per series, so equal values stay visible.
            dx = (j - (len(groups) - 1) / 2) * 0.012 * span
            pts = []
            for i, xv in enumerate(xs):
                m, h, _ = ci([num(r[metric]) for r in srows if r[x] == xv])
                if m is not None:
                    pts.append(((i if xcat else num(xv)) + dx, m, h))
            ax.errorbar([p[0] for p in pts], [p[1] for p in pts], yerr=[p[2] for p in pts],
                        marker="o", capsize=3, label=s[0], color=COLOR.get(s[0]))
        if xcat:
            ax.set_xticks(range(len(xs)), [xcat(v) for v in xs])
        ax.set_xlabel(xlabel or x)
        ax.set_ylabel(ylabel)
        if log:
            ax.set_yscale("log")
        ax.grid(alpha=0.25, linewidth=0.6)
        ax.legend(fontsize=8)
    return save(fig, args, f"{exp}.png", title)


def bars(args, exp, cat, panels, title, series=None, cat_label=None, color_by=None):
    """Bar panels: one bar per category (grouped by `series` if given)."""
    rows = DATA[exp]
    cats = list(cells(rows, [cat]).keys())
    sers = list(cells(rows, [series]).keys()) if series else [None]
    fig, axes = plt.subplots(1, len(panels), figsize=(4.4 * len(panels), 3.4), squeeze=False)
    width = 0.8 / len(sers)
    for ax, (metric, ylabel, log) in zip(axes[0], panels):
        for j, s in enumerate(sers):
            for i, c in enumerate(cats):
                runs = [r for r in rows if r[cat] == c[0] and (s is None or r[series] == s[0])]
                m, h, _ = ci([num(r[metric]) for r in runs])
                if m is None:
                    continue
                capped = any(r["capped"] == "true" for r in runs)
                key = runs[0][color_by] if color_by else (s[0] if s else c[0])
                color = COLOR.get(key, PALETTE[0])
                ax.bar(i + (j - (len(sers) - 1) / 2) * width, m, width * 0.92, yerr=h, capsize=3,
                       color=color, hatch="//" if capped else None, edgecolor="white",
                       label=(s[0] if s and i == 0 else None))
        ax.set_xticks(range(len(cats)), [(cat_label or str)(c[0]) for c in cats], rotation=30, ha="right")
        ax.set_ylabel(ylabel)
        if log:
            ax.set_yscale("log")
        ax.grid(axis="y", alpha=0.25, linewidth=0.6)
        if series:
            ax.legend(fontsize=8)
    return save(fig, args, f"{exp}.png", title)


def figures(args, exp):
    if exp == "storm":
        for r in DATA[exp]:
            r["cell"] = r["variant"].replace("/rate-500", ", rate 500")
        return [bars(args, exp, "cell",
                     [("tx_per_rumor", "data transmissions per rumor (log)", True),
                      ("coverage", "coverage", False)],
                     "Storm baseline, hops 3 (colour: suppression none / ids; hatched: stopped at the cap)",
                     color_by="suppression")]
    if exp == "scale":
        return [lines(args, exp, "users", "forwarding",
                      [("coverage", "coverage", False),
                       ("tx_per_delivered", "transmissions per delivery", False),
                       ("origin_tx_per_rumor", "origin's sends per rumor (log)", True),
                       ("lat_p99_ms", "delivery latency p99 (ms)", False)],
                      "Scale (5 % loss)", xlabel="users")]
    if exp == "loss":
        for r in DATA[exp]:
            r["series"] = f"{r['forwarding']}/ack-{r['ack']}"
        return [lines(args, exp, "loss", "series",
                      [("coverage", "coverage", False),
                       ("full_coverage", "rumors reaching every subscriber", False),
                       ("dgrams_per_delivered", "datagrams per delivery", False)],
                      "Loss × per-hop acknowledgement (64 users)", xlabel="loss per direction")]
    if exp == "fanout-hops":
        for r in DATA[exp]:
            r["series"] = f"fanout {r['fanout']}"
        return [lines(args, exp, "hops_cfg", "series",
                      [("coverage", "coverage", False),
                       ("full_coverage", "rumors reaching every subscriber", False),
                       ("tx_per_delivered", "transmissions per delivery", False)],
                      "Gossip fanout × hop limit (128 users, 5 % loss)", xcat=hops_label,
                      xlabel="hop limit")]
    if exp == "suppression":
        return [bars(args, exp, "variant",
                     [("coverage", "coverage (rumor or a newer version)", False),
                      ("stale_per_1k", "stale deliveries per 1000", False),
                      ("dedup_bytes_per_user", "suppression memory per user (B, log)", True)],
                     "Duplicate suppression under update bursts (hatched: capped)")]
    if exp == "churn":
        return [lines(args, exp, "offline", "forwarding",
                      [("coverage", "coverage of online subscribers", False),
                       ("publish_p99_ms", "publish completion p99 (ms)", False),
                       ("wasted_dgrams_per_rumor", "datagrams to offline users per rumor", False)],
                      "Churn (64 users)", xlabel="fraction of subscribers offline")]
    if exp == "zones":
        return [bars(args, exp, "forwarding",
                     [("coverage", "coverage", False),
                      ("tx_per_delivered", "transmissions per delivery", False),
                      ("queries_per_user_s", "directory queries per user per s", False)],
                     "Zones (4 zones, 64 users)")]
    if exp == "rate":
        return [bars(args, exp, "forward_rate",
                     [("peak_dgrams_per_s", "peak datagrams/s (100 ms bins)", False),
                      ("coverage", "coverage", False)],
                     "forward_rate under a 200 rumors/s burst (32 users)",
                     cat_label=lambda v: "unlimited" if v == "0" else f"{v}/s")]
    return []


METHOD = """\
## Method

`target/release/dissembench --experiment all --reps 5 --duration 5 --seed 2026`
runs every experiment ([`dissembench.rs`](../../crates/client/src/bin/dissembench.rs));
`python3 scripts/dissem_report.py` writes this file and the figures in
[docs/img/dissem/](../../docs/img/dissem/). One run is a fresh stand-in
directory (behind a relay with 2 ms delay, no loss) and N users in one process
on 127.0.0.1, each a `Disseminator` behind its own relay
([`p2p/relay.rs`](../../crates/client/src/p2p/relay.rs): 2 ms delay, the stated
loss in each direction, optional jitter; an offline user's relay drops
everything while its record stays in the directory), subscribed to its zone(s).
Publishers are an open-loop Poisson stream of incident summaries from random
online users for 5 s (the `suppression` and `zones` experiments add update
bursts and acknowledgements; `rate` is a 1 s burst; the 256-user `scale` runs
publish for 3 s so the relays' per-sender sockets stay inside macOS's 16 Ki
ephemeral ports); the run then waits until no
send is in flight and the network has been quiet for 200 ms (at most 20 s). A
run whose relays carry more than 150,000 datagrams is stopped (every peer shut
down) and marked *capped*. Each cell is repeated 5 times in a shuffled order
with fresh sockets, users and directory; tables give mean ± 95 % confidence
interval (Student t over the 5 run means). Every experiment other than `rate`
(and one marked storm row) runs with `forward_rate = 0` (unlimited), so the
token bucket is measured on its own; P2P settings are the P2P study's defaults (bare datagrams, per-message
acks, 30 ms first retry, 6 attempts).

| Metric | Definition |
|---|---|
| coverage | mean over rumors of (subscribers that delivered it, or a newer version of the same item) / (online subscribers of its zone, origin excluded) |
| coverage_exact | the same, counting only that exact rumor (a superseded version that was suppressed counts as a miss) |
| full_coverage | fraction of rumors with coverage 1 |
| final_coverage | coverage of the last version of items that had updates |
| tx per rumor / delivery | data transmissions (P2P attempts, retries included) / rumors published or / first deliveries |
| datagrams per rumor / delivery | everything the users' relays forwarded (data and acks) |
| dup per delivered | copies the suppression layer recognised and dropped / first deliveries |
| app dup per delivered | copies handed to the application beyond the first (only without suppression) |
| stale per 1k | deliveries of a version older than one the user had already delivered, per 1000 deliveries |
| origin tx per rumor | sends the origin itself made per rumor (its burst); busiest peer share: the most-loaded user's share of all transmissions |
| latency | origin's publish → first delivery at each subscriber (one clock); publish = the origin's `publish` call until its own sends were acknowledged or failed |
| queries | directory `Query` requests (subscriber lists, cached 2 s per user and zone) per rumor and per user per second |
| wasted datagrams | datagrams sent to offline users (dropped by their relay) per rumor |
| dedup memory | per-user estimate: ids ≈ 80 B per remembered id (+125 B per item for `versioned`); bloom = 2 × bits / 8 |
| peak datagrams/s | largest 100 ms bin of relay datagrams, × 10 |
| CPU | process CPU time / wall time (% of one core), setup included |
"""


# ---- what the data says (numbers pulled from the runs) ----

def recommendation():
    sc = lambda f, n, m: V("scale", m, forwarding=f, users=n)  # noqa: E731
    return [
        "## Recommended defaults", "",
        "| knob | choice | evidence |",
        "|---|---|---|",
        f"| forwarding | **flood** (ring overlay of the zone's members) | 100 % coverage and 100 % of rumors complete at "
        f"16–256 users with 5 % loss, {sc('flood', 64, 'tx_per_delivered'):.2f} transmissions per delivery; gossip costs the "
        f"same and reaches {P(sc('gossip', 64, 'coverage'))} with {P(sc('gossip', 64, 'full_coverage'), 0)} of rumors complete "
        f"at 64 users; the origin sends 4 per rumor instead of {sc('direct', 256, 'origin_tx_per_rumor'):.0f} (direct, 256 users) "
        "(scale, loss, churn) |",
        "| suppression | **versioned** | the only one with zero stale deliveries, "
        f"{P(1 - V('suppression', 'tx_per_rumor', variant='versioned') / V('suppression', 'tx_per_rumor', variant='ids'), 0)} "
        "fewer transmissions than ids under updates, coverage equal to ids; bloom ≥ 8 Ki bits only where items are "
        "never updated (suppression) |",
        "| fanout | **4** | gossip's knee (fanout-hops); flood's overlay degree, about 4 in-neighbours per user, is what "
        "makes it tolerate loss without acks |",
        "| hops | **auto**: flood = overlay diameter + 2; gossip = ⌈log₄ n⌉ + 2 | any fixed limit of 2–4 hops lost most "
        "subscribers at 32–128 users (storm, fanout-hops) |",
        "| forward_rate | **500/s per user** | never binds at a 200 rumors/s burst, 50/s cut coverage to "
        f"{P(V('rate', 'coverage', forward_rate=50))} (rate); not a substitute for suppression (storm) |",
        "| P2P ack | per-message (unchanged) | flood without acks still reaches 99.9 % at 20 % loss, but 94 % of rumors "
        "complete instead of 100 % (loss) |",
        "",
        "**When direct is better.** In this testbed `direct` was cheaper (1.1 transmissions per delivery against 4.5), "
        "faster (p99 tens of ms against hundreds at 256 users) and complete at every size, because every user has an "
        "unlimited loopback uplink. It concentrates all sends on the origin (N − 1 per rumor) and every `publish` waits "
        "~0.6 s when any subscriber is offline. For zones of a few dozen users on reasonable links it is a sound "
        "alternative; flood is the default because its per-user load is bounded by the fanout whatever the zone size, "
        "which is what the dissemination requirement asks for.",
        "",
        "**Gossip, measured honestly.** Forward-once push gossip converges to the epidemic limit "
        "x = 1 − e^(−fanout·x) (98 % at fanout 4) and almost never reaches every subscriber at 64+ users; it also loses "
        "the most under loss without acks and under churn. It is the simplest to reason about, but on every metric "
        "measured here flood with the auto hop rule matched or beat it on coverage, at about 4 % more transmissions "
        f"per delivery and a slightly higher latency at 64 users (p50 {sc('flood', 64, 'lat_p50_ms'):.0f} vs "
        f"{sc('gossip', 64, 'lat_p50_ms'):.0f} ms, p99 {sc('flood', 64, 'lat_p99_ms'):.0f} vs {sc('gossip', 64, 'lat_p99_ms'):.0f} ms; "
        "flood's overlay paths are longer).",
        "",
    ]


def epidemic(f):
    """Fraction reached by forward-once push gossip with fanout f (large n): x = 1 − e^(−f·x)."""
    x = 0.5
    for _ in range(200):
        x = 1 - math.exp(-f * x)
    return x


def bloom_fp(n, m, k=4):
    return (1 - math.exp(-k * n / m)) ** k


def notes(exp):
    out = ["**What the data says.**", ""]
    if exp == "fanout-hops":
        fx = lambda f, h, m: V(exp, m, fanout=f, hops_cfg=h)  # noqa: E731
        out += [
            f"- **A fixed hop limit is far too small for forward-once gossip at 128 users.** "
            f"With fanout 4, hops 2/3/4 reached {P(fx(4, 2, 'coverage'))}, {P(fx(4, 3, 'coverage'))} "
            f"and {P(fx(4, 4, 'coverage'))} of subscribers; even fanout 6 with 4 hops reached "
            f"{P(fx(6, 4, 'coverage'))}. Every hop-limited rumor stops early (`hop_limited` column).",
            f"- **With the auto rule (⌈log_f n⌉ + 2 hops) coverage is the forward-once epidemic limit**, "
            f"the root of x = 1 − e^(−f·x): measured {P(fx(2, 0, 'coverage'))} / {P(fx(3, 0, 'coverage'))} / "
            f"{P(fx(4, 0, 'coverage'))} / {P(fx(6, 0, 'coverage'))} for fanout 2 / 3 / 4 / 6 against "
            f"{P(epidemic(2))} / {P(epidemic(3))} / {P(epidemic(4))} / {P(epidemic(6))} predicted. Extra hops "
            "cannot fix this: a user that no forwarder happened to pick is never reached.",
            f"- **So gossip almost never reaches every subscriber.** With fanout 4 only "
            f"{P(fx(4, 0, 'full_coverage'), 0)} of rumors reached all 127; fanout 6 raises that to "
            f"{P(fx(6, 0, 'full_coverage'), 0)} and coverage to {P(fx(6, 0, 'coverage'))}, at "
            f"{fx(6, 0, 'tx_per_delivered'):.1f} instead of {fx(4, 0, 'tx_per_delivered'):.1f} transmissions per delivery.",
            "- *Choice if gossip is used:* fanout 4 with the auto hop rule (the knee: fanout 3 loses another "
            "4.5 points, fanout 6 doubles the traffic). Never a fixed small hop limit.",
        ]
    elif exp == "suppression":
        ids, b1, b8, b64, ver, none = ("ids", "bloom-1024", "bloom-8192", "bloom-65536", "versioned", "none")
        e = lambda v, m: V(exp, m, variant=v)  # noqa: E731
        n_ids = e(ids, "dedup_entries_per_user")
        out += [
            f"- **No suppression is a storm even with gossip's fanout of 4**: all 5 runs hit the datagram cap "
            f"(4 + 4² + … + 4⁵ = 1,364 transmissions per rumor by construction at the auto limit of 5 hops; "
            f"{F(e(none, 'tx_per_rumor'))} measured before the cap, against {F(e(ids, 'tx_per_rumor'))} with ids) and the application received {e(none, 'app_dup_per_delivered'):.1f} extra copies per delivery.",
            f"- **A 1 Ki-bit Bloom filter loses rumors**: coverage {P(e(b1, 'coverage'))} against {P(e(ids, 'coverage'))} "
            f"for exact ids (exact-rumor coverage {P(e(b1, 'coverage_exact'))} vs {P(e(ids, 'coverage_exact'))}; "
            f"last versions {P(e(b1, 'final_coverage'))} vs {P(e(ids, 'final_coverage'))}). Each user inserts about "
            f"{n_ids:.0f} ids in a 5 s run, so its false-positive rate climbs to "
            f"{P(bloom_fp(n_ids, 1024), 0)} by the end (k = 4); at 8 Ki bits it is {P(bloom_fp(n_ids, 8192), 2)}.",
            f"- **8 Ki bits is indistinguishable from exact ids** (coverage {P(e(b8, 'coverage'))}, exact "
            f"{P(e(b8, 'coverage_exact'))}) in 2 KiB per user against an estimated {F(e(ids, 'dedup_bytes_per_user') / 1024, 0)} KiB "
            "for the id set at this load; 64 Ki bits buys nothing more here.",
            f"- **Only `versioned` prevents stale deliveries**: 0 against {e(ids, 'stale_per_1k'):.0f} (ids) and "
            f"{e(b8, 'stale_per_1k'):.0f} (bloom-8192) per 1000 deliveries under this deliberately reordered workload "
            "(updates 10 ms apart, 0–20 ms jitter, 5 % loss). It also forwards "
            f"{P(1 - e(ver, 'tx_per_rumor') / e(ids, 'tx_per_rumor'), 0)} fewer transmissions per rumor "
            f"({F(e(ver, 'tx_per_rumor'))} vs {F(e(ids, 'tx_per_rumor'))}), because a superseded version is dropped "
            f"instead of forwarded ({e(ver, 'obsolete_per_delivered'):.2f} obsolete copies per delivery). Its "
            f"exact-rumor coverage ({P(e(ver, 'coverage_exact'))}) is low by design; counting \"this version or a newer "
            f"one\" it is {P(e(ver, 'coverage'))}, and the last versions reach {P(e(ver, 'final_coverage'))}, the same as ids.",
            f"- Cost: the largest memory (about {F(e(ver, 'dedup_bytes_per_user') / 1024, 0)} KiB per user here, "
            "bounded by `seen_cap` and `max_age`; no early evictions in any run).",
            "- *Choice:* `versioned`. A fixed-memory Bloom filter of ≥ 8 Ki bits is the alternative where items "
            "are never updated, but it cannot order versions.",
        ]
    elif exp == "zones":
        z = lambda f, m: V(exp, m, forwarding=f)  # noqa: E731
        total = sum(num(r["nonsub_deliveries"]) for r in DATA[exp])
        out += [
            f"- **No item reached a non-subscriber**: {total:.0f} deliveries to users outside the zone in all "
            f"{len(DATA[exp])} runs (incident summaries, updates and acknowledgements, 4 zones, about "
            f"{z('gossip', 'subscribers'):.0f} subscribers per zone), and no rumor was ever forwarded through a "
            "non-subscriber (`not_subscribed` = 0): the `sub:<zone>` query returns only the zone's members, "
            "and an acknowledgement reaches the incident's owner, who is in the zone.",
            f"- Coverage: direct {P(z('direct', 'coverage'))}, flood {P(z('flood', 'coverage'))}, gossip "
            f"{P(z('gossip', 'coverage'))} ({P(z('gossip', 'full_coverage'), 0)} of rumors complete).",
            f"- **Directory load**: {z('direct', 'queries_per_rumor'):.2f} queries per rumor with direct (only "
            f"origins ask) against {z('flood', 'queries_per_rumor'):.1f} (flood) and {z('gossip', 'queries_per_rumor'):.1f} "
            f"(gossip), where every forwarder refreshes its 2 s cached view: "
            f"{z('gossip', 'queries_per_user_s'):.2f} queries per user per second, independent of the rumor rate.",
        ]
    elif exp == "rate":
        r = lambda v, m: V(exp, m, forward_rate=v)  # noqa: E731
        out += [
            f"- **50 forwards/s per user is too low for a burst**: coverage fell to {P(r(50, 'coverage'))} "
            f"(against {P(r(0, 'coverage'))} unlimited), with {r(50, 'rate_limited'):.0f} forwarding decisions truncated per run; "
            f"it did halve the peak ({F(r(50, 'peak_dgrams_per_s'))} vs {F(r(0, 'peak_dgrams_per_s'))} datagrams/s).",
            f"- **500/s never bound**: coverage {P(r(500, 'coverage'))}, no rumor rate-limited, the same peak as "
            f"unlimited within the interval. A user's forwarding demand here is fanout × burst rate ≈ 4 × 200 = "
            "800 transmissions/s, under the bucket's 500 tokens plus 500/s refill over the 1 s burst.",
            "- *Choice:* 500 per user per second: it costs nothing at a 200 rumors/s burst and caps any one user at "
            "1000 forwards in a second if something goes wrong (see the storm experiment's rate-500 row).",
        ]
    elif exp == "storm":
        st = lambda f, sup, m, rate=0: V(exp, m, forwarding=f, suppression=sup, forward_rate=rate)  # noqa: E731
        cap_s = lambda rate: [num(r["capped_at_s"]) for r in pick(exp, forwarding="flood-all", suppression="none",  # noqa: E731
                                                                   forward_rate=rate)]
        c0, c5 = cap_s(0), cap_s(500)
        n = 31
        theory = n + n * (n - 1) + n * (n - 1) * (n - 2)
        out += [
            f"- **Flooding every subscriber without suppression is the broadcast storm**: every run hit the "
            f"150,000-datagram cap after {min(c0):.1f}–{max(c0):.1f} s, peaking at "
            f"{F(st('flood-all', 'none', 'peak_dgrams_per_s'))} datagrams/s and {st('flood-all', 'none', 'cpu_pct'):.0f} % CPU, "
            f"having finished only 1–3 publishes. With 31 receivers and 3 hops one rumor costs "
            f"31 + 31·30 + 930·29 = {theory:,} transmissions (≈ N^hops); the application received "
            f"{st('flood-all', 'none', 'app_dup_per_delivered'):.0f} copies of each item it had already seen.",
            f"- **Suppression alone removes the storm**: flood-all with exact ids sends "
            f"{F(st('flood-all', 'ids', 'tx_per_rumor'))} transmissions per rumor (31², one round of re-sends that are "
            f"all duplicates: {st('flood-all', 'ids', 'dup_per_delivered'):.0f} per delivery) instead of ~28,000, still "
            f"31× what `direct` needs ({F(st('direct', 'ids', 'tx_per_rumor'))}).",
            f"- **The rate limit alone does not**: flood-all without suppression and `forward_rate` = 500 still hit "
            f"the cap in all 5 runs, only later ({min(c5):.1f}–{max(c5):.1f} s): 32 users × 500 forwards/s is "
            "itself 16,000 transmissions/s. It is a safety valve, not a substitute for suppression.",
            f"- **Bounded fanout keeps even suppression-free forwarding small** (flood {F(st('flood', 'none', 'tx_per_rumor'))}, "
            f"gossip {F(st('gossip', 'none', 'tx_per_rumor'))} per rumor), but a fixed limit of 3 hops is too short: flood "
            f"reached {P(st('flood', 'ids', 'coverage'))} of subscribers (its ring overlay needs more hops at 32 users; "
            f"the auto rule gives diameter + 2) and gossip {P(st('gossip', 'ids', 'coverage'))}. Without suppression gossip "
            f"reached more ({P(st('gossip', 'none', 'coverage'))}) because every copy is forwarded again, at "
            f"{P(st('gossip', 'none', 'tx_per_rumor') / st('gossip', 'ids', 'tx_per_rumor') - 1, 0)} more transmissions "
            f"and {st('gossip', 'none', 'app_dup_per_delivered'):.1f} duplicate deliveries per item.",
        ]
    elif exp == "scale":
        sc = lambda f, n, m: V(exp, m, forwarding=f, users=n)  # noqa: E731
        out += [
            f"- **Flood (ring overlay, hops = diameter + 2) reached every subscriber with every rumor at all three "
            f"sizes** ({P(sc('flood', 256, 'coverage'))} coverage, {P(sc('flood', 256, 'full_coverage'), 0)} of rumors "
            f"complete at 256 users) for {sc('flood', 64, 'tx_per_delivered'):.2f} transmissions per delivery. "
            f"Gossip cost about the same ({sc('gossip', 64, 'tx_per_delivered'):.2f} at 64 users) but reached "
            f"{P(sc('gossip', 64, 'coverage'))} / {P(sc('gossip', 256, 'coverage'))} at 64 / 256 users, and only "
            f"{P(sc('gossip', 64, 'full_coverage'), 0)} / {P(sc('gossip', 256, 'full_coverage'), 0)} of rumors reached "
            "everyone (the epidemic limit, see fanout-hops).",
            f"- **Direct is the cheapest and fastest in this testbed**: 100 % coverage, "
            f"{sc('direct', 256, 'tx_per_delivered'):.2f} transmissions and {sc('direct', 256, 'dgrams_per_delivered'):.2f} "
            f"datagrams per delivery, p99 latency {sc('direct', 256, 'lat_p99_ms'):.0f} ms at 256 users against "
            f"{sc('flood', 256, 'lat_p99_ms'):.0f} ms (flood, {sc('flood', 256, 'hops_mean'):.1f} hops on average) and "
            f"{sc('gossip', 256, 'lat_p99_ms'):.0f} ms (gossip). Its cost is all on the origin: "
            f"{sc('direct', 256, 'origin_tx_per_rumor'):.0f} sends per rumor at 256 users against 4, and its `publish` "
            f"takes {sc('direct', 256, 'publish_p99_ms'):.0f} ms at p99 against {sc('flood', 256, 'publish_p99_ms'):.0f} ms. "
            "The testbed gives every user the same unlimited loopback uplink, so an origin's own link never "
            "saturates here; on a phone over a weak radio link those 255 sends are the bottleneck.",
            f"- Per-user directory load stays flat with size for the forwarding schemes "
            f"({sc('flood', 16, 'queries_per_user_s'):.2f} → {sc('flood', 256, 'queries_per_user_s'):.2f} queries per user "
            "per second: one subscriber-list refresh per 2 s while forwarding).",
            "- At 256 users gossip's latency tail is wide and noisy (p99 "
            f"{S(exp, 'lat_p99_ms', forwarding='gossip', users=256)} ms); its runs used the most CPU "
            f"({sc('gossip', 256, 'cpu_pct'):.0f} %) and the relays' per-sender sockets (5–8 thousand descriptors), "
            "so part of that tail is the single-process testbed.",
        ]
    elif exp == "loss":
        lo = lambda f, a, l, m: V(exp, m, forwarding=f, ack=a, loss=l)  # noqa: E731
        L20, L5 = "0.2000", "0.0500"
        out += [
            f"- **Direct without per-hop acks loses exactly the link loss**: {P(lo('direct', 'none', L5, 'coverage'))} / "
            f"{P(lo('direct', 'none', L20, 'coverage'))} coverage at 5 / 20 % loss; with acks it is 100 % at "
            f"{lo('direct', 'per-message', L20, 'dgrams_per_delivered'):.2f} datagrams per delivery and a p99 of "
            f"{lo('direct', 'per-message', L20, 'lat_p99_ms'):.0f} ms (retries).",
            f"- **Gossip's redundancy does not replace per-hop acks**: at 20 % loss gossip reached "
            f"{P(lo('gossip', 'none', L20, 'coverage'))} without acks against {P(lo('gossip', 'per-message', L20, 'coverage'))} "
            f"with them ({P(lo('gossip', 'none', L20, 'full_coverage'), 0)} vs {P(lo('gossip', 'per-message', L20, 'full_coverage'), 0)} "
            "of rumors complete). Forward-once gossip has no second chance: a lost copy to a user that nobody else "
            "picked is a miss. At 5 % the difference is within the intervals "
            f"({S(exp, 'coverage', forwarding='gossip', ack='none', loss=L5)} vs "
            f"{S(exp, 'coverage', forwarding='gossip', ack='per-message', loss=L5)}).",
            f"- **Flood's redundancy nearly does**: every user has about four in-neighbours on the overlay, so without "
            f"acks it still reached {P(lo('flood', 'none', L5, 'coverage'))} at 5 % and {P(lo('flood', 'none', L20, 'coverage'), 2)} "
            f"at 20 % loss ({P(lo('flood', 'none', L20, 'full_coverage'), 0)} of rumors complete, 100 % with acks), for "
            f"{lo('flood', 'none', L20, 'dgrams_per_delivered'):.2f} instead of {lo('flood', 'per-message', L20, 'dgrams_per_delivered'):.2f} "
            "datagrams per delivery.",
            f"- Acks cost the origin time, not coverage: `publish` p99 at 20 % loss is "
            f"{lo('flood', 'per-message', L20, 'publish_p99_ms'):.0f} ms (flood) / {lo('direct', 'per-message', L20, 'publish_p99_ms'):.0f} ms "
            f"(direct) with acks against ~{lo('flood', 'none', L20, 'publish_p99_ms'):.0f} ms without; delivery latency "
            "barely changes because the first copy usually arrives.",
            "- *Choice:* keep the P2P default (per-message acks). `ack` is a per-peer P2P setting shared with direct "
            "messages; turning it off for rumors only would save about half the datagrams with flood at ≤ 5 % loss.",
        ]
    elif exp == "churn":
        ch = lambda f, o, m: V(exp, m, forwarding=f, offline=o)  # noqa: E731
        O10, O25 = "0.1000", "0.2500"
        out += [
            f"- **Direct still reaches every online subscriber** but every `publish` now waits for its sends to "
            f"offline users to fail: p50 {ch('direct', O10, 'publish_p50_ms'):.0f} ms with 10 % offline against "
            f"{ch('direct', '0.0000', 'publish_p50_ms'):.0f} ms, and {ch('direct', O25, 'wasted_dgrams_per_rumor'):.0f} "
            "datagrams per rumor go to offline users at 25 %.",
            f"- **Gossip loses coverage in proportion**: {P(ch('gossip', '0.0000', 'coverage'))} → "
            f"{P(ch('gossip', O10, 'coverage'))} → {P(ch('gossip', O25, 'coverage'))} of online subscribers at 0 / 10 / 25 % "
            "offline: a forward to an offline user is a lost forward, and forward-once never retries elsewhere "
            f"({ch('gossip', O25, 'forward_failed'):.0f} failed forwards per run).",
            f"- **Flood held up better**: {P(ch('flood', O10, 'coverage'))} at 10 % and {P(ch('flood', O25, 'coverage'))} "
            f"at 25 % offline (several in-neighbours per user), but all-or-nothing per run: at 25 % three runs "
            f"delivered every rumor to everyone and two delivered none completely (coverage ≈ 97.8 %: some online "
            f"users had every overlay path running through offline users, so the hop budget ran out). It also wastes "
            f"the most traffic ({ch('flood', O25, 'wasted_dgrams_per_rumor'):.0f} datagrams per rumor), since a fixed "
            "overlay keeps sending to the same dead neighbours, and its `publish` p99 is bimodal: ~0.56 s, or ~1.9 s "
            "(the P2P layer's full retry budget) in 4 of 10 runs with offline users.",
            "- Offline users stay in the directory here (their presence has not expired yet), which is the worst "
            "case; heartbeat expiry removes them from the `sub:` query and from every view within `view_refresh`.",
        ]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="experiments/dissem")
    ap.add_argument("--img", default="docs/img/dissem")
    args = ap.parse_args()
    os.makedirs(args.img, exist_ok=True)
    for exp in EXPERIMENTS:
        path = os.path.join(args.data, f"{exp}.csv")
        if os.path.exists(path):
            DATA[exp] = list(csv.DictReader(open(path)))
    total = sum(len(v) for v in DATA.values())
    md = ["# Dissemination study: summary", "",
          f"Generated by `scripts/dissem_report.py` from the CSVs in this folder ({total} runs, "
          "one row each, written by `target/release/dissembench`; `runs.csv` is all of them). "
          "Cells: mean ± 95 % confidence interval (Student t) over the repetitions; latencies in ms.",
          "", METHOD]
    md += recommendation()
    for exp, (title, keys, metrics) in EXPERIMENTS.items():
        rows = DATA.get(exp)
        if not rows:
            continue
        incomplete = sum(r["completed"] == "false" for r in rows)
        capped = sum(r["capped"] == "true" for r in rows)
        durs = " or ".join(f"{d:g}" for d in sorted({float(r["duration_s"]) for r in rows}))
        md += [f"## {title}", "",
               f"{len(rows)} runs; {float(rows[0]['rate']):g} new rumors/s, "
               f"{durs} s per run. Runs capped: {capped}; "
               f"runs that hit the drain limit: {incomplete}.", ""]
        head = keys + ["n"] + metrics
        md.append("| " + " | ".join(h.replace("_cfg", "") for h in head) + " |")
        md.append("|" + "---|" * len(head))
        for key, runs in cells(rows, keys).items():
            shown = [hops_label(k) if keys[i] == "hops_cfg" else k for i, k in enumerate(key)]
            line = shown + [str(len(runs))] + [cell_value(runs, m) for m in metrics]
            md.append("| " + " | ".join(line) + " |")
        md.append("")
        md += figures(args, exp)
        md.append("")
        md += notes(exp)
        md.append("")
    out = os.path.join(args.data, "summary.md")
    open(out, "w").write("\n".join(md))
    print("wrote", out)


if __name__ == "__main__":
    main()
