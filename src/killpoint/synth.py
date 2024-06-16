"""Seeded generator for EV-charger meter readings with recorded ground truth.

Chargers report the energy delivered in each 30-second interval of a charging
session. The generator injects the failure modes the stream processor has to
survive and writes what it injected to `truth.json`:

* duplicate resends (same `reading_seq`, delayed 1-120 s), plus resends of
  readings delivered just before an offline site dropped, which arrive after
  their windows are long finalised;
* out-of-order delivery within a partition, up to 90 s;
* one site offline for 40 minutes that then flushes its buffer;
* implausible energy spikes;
* one partition that receives nothing for 20 minutes.

The offline site's flush time is chosen so the 10-minute lateness boundary falls
in the middle of a window. Which buffered readings are beyond lateness is then
the same for any watermark that trails the newest event time by less than about
seven minutes, and the truth does not depend on batching or partition skew.
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import EPOCH0, INTERVAL_S, LATENESS_S, OUT_OF_ORDER_S, WINDOW_S, SynthConfig
from .log import partition_for

RATED_W_CHOICES = (7_400, 11_000, 22_000, 50_000, 150_000)
RATED_W_WEIGHTS = (30, 30, 20, 15, 5)
FLUSH_JITTER_S = 45
# T1 (flush time) is congruent to this modulo the window length, which puts the
# lateness boundary T1 - OUT_OF_ORDER_S - LATENESS_S in the middle of a window.
FLUSH_PHASE_S = (WINDOW_S // 2 + OUT_OF_ORDER_S + LATENESS_S) % WINDOW_S

READING_FIELDS = (
    "charger_id",
    "site_id",
    "session_id",
    "reading_seq",
    "event_ts",
    "interval_s",
    "energy_wh",
    "arrival_ts",
    "copy",
)


@dataclass
class Dataset:
    chargers: list[dict[str, Any]]
    readings: list[dict[str, Any]]
    truth: dict[str, Any]

    @property
    def rated_w(self) -> dict[str, int]:
        return {c["charger_id"]: c["rated_w"] for c in self.chargers}


def window_start(ts: int) -> int:
    return ts - ts % WINDOW_S


def _make_chargers(cfg: SynthConfig, rng: random.Random) -> list[dict[str, Any]]:
    chargers = []
    for s in range(cfg.sites):
        for k in range(cfg.chargers_per_site):
            cid = f"CH-{s + 1:02d}-{k + 1:02d}"
            chargers.append(
                {
                    "charger_id": cid,
                    "site_id": f"SITE-{s + 1:02d}",
                    "rated_w": rng.choices(RATED_W_CHOICES, RATED_W_WEIGHTS)[0],
                    "partition": partition_for(cid, cfg.partitions),
                }
            )
    return chargers


def _flush_time(cfg: SynthConfig) -> int:
    """Largest offset t <= duration - 10 min with t = FLUSH_PHASE_S (mod window)."""
    limit = cfg.duration_s - 600
    t = limit - ((limit - FLUSH_PHASE_S) % WINDOW_S)
    return t


class _Sessions:
    def __init__(self, cfg: SynthConfig, chargers: list[dict[str, Any]], quiet: tuple[int, int]):
        self.cfg = cfg
        self.quiet = quiet
        self.by_charger: dict[str, list[tuple[int, int]]] = {}
        self.placed: list[dict[str, Any]] = []
        self.chargers = {c["charger_id"]: c for c in chargers}

    def fits(self, charger_id: str, start: int, dur: int, idle_partition: int) -> bool:
        end = start + dur
        if end > self.cfg.duration_s or start < 0:
            return False
        for s, e in self.by_charger.get(charger_id, ()):
            if start < e + 120 and s < end + 120:
                return False
        if self.chargers[charger_id]["partition"] == idle_partition:
            q0, q1 = self.quiet
            if start < q1 and q0 < end:
                return False
        return True

    def add(self, charger_id: str, start: int, dur: int) -> None:
        self.by_charger.setdefault(charger_id, []).append((start, start + dur))
        self.placed.append({"charger_id": charger_id, "start": start, "dur": dur})


def generate(cfg: SynthConfig) -> Dataset:
    rng = random.Random(cfg.seed)
    chargers = _make_chargers(cfg, rng)
    by_id = {c["charger_id"]: c for c in chargers}

    # -- layout of the injected events (offsets from EPOCH0) ------------------
    offline_site = f"SITE-{rng.randrange(cfg.sites) + 1:02d}"
    flush_rel = _flush_time(cfg)
    outage_rel = flush_rel - cfg.offline_s
    idle_partition = rng.randrange(cfg.partitions)
    idle_from = (cfg.duration_s // 6 // INTERVAL_S) * INTERVAL_S
    quiet = (idle_from, idle_from + cfg.idle_s)
    if quiet[1] + 120 >= outage_rel:
        raise ValueError("duration too short for the idle gap and the outage")

    # -- sessions ---------------------------------------------------------------
    sessions = _Sessions(cfg, chargers, quiet)
    for _ in range(cfg.sessions):
        for _attempt in range(60):
            charger = rng.choice(chargers)["charger_id"]
            dur = int(rng.gauss(cfg.session_mean_s, cfg.session_mean_s * 0.45))
            dur = max(8 * 60, min(75 * 60, dur)) // INTERVAL_S * INTERVAL_S
            start = rng.randrange(0, max(1, cfg.duration_s - dur))
            if sessions.fits(charger, start, dur, idle_partition):
                sessions.add(charger, start, dur)
                break

    # The idle partition needs traffic before and after its gap, or there is no
    # gap to detect. Cover both sides with a few sessions on its chargers.
    idle_chargers = [c["charger_id"] for c in chargers if c["partition"] == idle_partition]
    before = max(0, quiet[0] - 1200)
    around = [
        (before, quiet[0] - before),
        (before, quiet[0] - before),
        (quiet[1], 1200),
        (quiet[1] + 60, 1200),
    ]
    for start, dur in around:
        for charger in rng.sample(idle_chargers, len(idle_chargers)):
            if sessions.fits(charger, start, dur, idle_partition):
                sessions.add(charger, start, dur)
                break

    # Make sure the offline site has traffic that ends up beyond the lateness
    # bound (started early in the outage) and inside it (running at the end).
    site_chargers = [c["charger_id"] for c in chargers if c["site_id"] == offline_site]
    forced = [
        (outage_rel - 400, 1500),
        (outage_rel + 200, 1500),
        (outage_rel + 900, 1200),
        (outage_rel + 1400, 1200),
        (flush_rel - 1000, 1200),
        (flush_rel - 700, 1200),
    ]
    for start, dur in forced:
        for charger in rng.sample(site_chargers, len(site_chargers)):
            if sessions.fits(charger, start, dur, idle_partition):
                sessions.add(charger, start, dur)
                break

    # -- readings -----------------------------------------------------------------
    next_seq: dict[str, int] = {}
    readings: list[dict[str, Any]] = []
    ordered = sorted(sessions.placed, key=lambda s: (s["start"], s["charger_id"]))
    for n, sess in enumerate(ordered, start=1):
        charger = by_id[sess["charger_id"]]
        rated = charger["rated_w"]
        cap = rated * INTERVAL_S // 3600
        session_id = f"S-{n:05d}"
        frac = rng.uniform(0.35, 0.95)
        count = sess["dur"] // INTERVAL_S
        for i in range(count):
            progress = i / count
            taper = 1.0 - 0.5 * max(0.0, (progress - 0.8) / 0.2)
            wh = round(rated * frac * taper * rng.uniform(0.96, 1.04) * INTERVAL_S / 3600)
            seq = next_seq.get(charger["charger_id"], 0)
            next_seq[charger["charger_id"]] = seq + 1
            readings.append(
                {
                    "charger_id": charger["charger_id"],
                    "site_id": charger["site_id"],
                    "session_id": session_id,
                    "reading_seq": seq,
                    "event_ts": EPOCH0 + sess["start"] + i * INTERVAL_S,
                    "interval_s": INTERVAL_S,
                    "energy_wh": max(1, min(cap, wh)),
                    "arrival_ts": 0,
                    "copy": 0,
                }
            )

    outage_ts = (EPOCH0 + outage_rel, EPOCH0 + flush_rel)
    flush_abs = EPOCH0 + flush_rel

    def buffered(r: dict[str, Any]) -> bool:
        return r["site_id"] == offline_site and outage_ts[0] <= r["event_ts"] < outage_ts[1]

    def resent_at_flush(r: dict[str, Any]) -> bool:
        return r["site_id"] == offline_site and outage_ts[0] - 150 <= r["event_ts"] < outage_ts[0]

    # -- spikes ---------------------------------------------------------------------
    spike_pool = [i for i, r in enumerate(readings) if not buffered(r) and not resent_at_flush(r)]
    spike_idx = set(rng.sample(spike_pool, min(cfg.spikes, len(spike_pool))))
    for i in spike_idx:
        r = readings[i]
        cap = by_id[r["charger_id"]]["rated_w"] * INTERVAL_S // 3600
        r["energy_wh"] = int(cap * rng.uniform(2.5, 8.0)) + 2

    # -- delivery ---------------------------------------------------------------------
    for r in readings:
        if buffered(r):
            r["arrival_ts"] = flush_abs + rng.randint(0, FLUSH_JITTER_S)
        else:
            delay = rng.randint(1, 8)
            if rng.random() < cfg.out_of_order_rate:
                delay += rng.randint(10, cfg.out_of_order_max_s)
            r["arrival_ts"] = r["event_ts"] + delay

    dup_pool = [
        i
        for i, r in enumerate(readings)
        if i not in spike_idx and not buffered(r) and not resent_at_flush(r)
    ]
    dup_count = round(cfg.duplicate_rate * len(dup_pool))
    duplicates: list[dict[str, Any]] = []
    for i in sorted(rng.sample(dup_pool, dup_count)):
        r = readings[i]
        duplicates.append({**r, "arrival_ts": r["arrival_ts"] + rng.randint(1, 120), "copy": 1})
    flush_resends = 0
    for r in readings:
        if resent_at_flush(r):
            duplicates.append(
                {**r, "arrival_ts": flush_abs + rng.randint(0, FLUSH_JITTER_S), "copy": 1}
            )
            flush_resends += 1

    everything = readings + duplicates
    everything.sort(
        key=lambda r: (r["arrival_ts"], r["event_ts"], r["charger_id"], r["reading_seq"], r["copy"])
    )

    # -- truth --------------------------------------------------------------------------
    cutoff_end = flush_abs - OUT_OF_ORDER_S - LATENESS_S - WINDOW_S // 2
    beyond = [
        [r["charger_id"], r["reading_seq"]]
        for r in readings
        if buffered(r) and window_start(r["event_ts"]) + WINDOW_S <= cutoff_end
    ]
    n_buffered = sum(1 for r in readings if buffered(r))
    idle_arrivals = sorted(
        r["arrival_ts"] for r in everything if by_id[r["charger_id"]]["partition"] == idle_partition
    )
    gaps = [(b - a, a, b) for a, b in zip(idle_arrivals, idle_arrivals[1:], strict=False)]
    gap_s, gap_from, gap_to = max(gaps)
    truth: dict[str, Any] = {
        "seed": cfg.seed,
        "readings_total": len(everything),
        "readings_unique": len(readings),
        "duplicates": {
            "total": len(duplicates),
            "resent_within_seconds": len(duplicates) - flush_resends,
            "resent_after_window_finalised": flush_resends,
        },
        "spikes": sorted(
            [readings[i]["charger_id"], readings[i]["reading_seq"]] for i in spike_idx
        ),
        "offline": {
            "site": offline_site,
            "outage_start_ts": outage_ts[0],
            "flush_ts": flush_abs,
            "buffered": n_buffered,
            "within_lateness": n_buffered - len(beyond),
            "beyond_lateness": len(beyond),
            "beyond_lateness_ids": sorted(beyond),
        },
        "idle": {
            "partition": idle_partition,
            "last_arrival_before_gap": gap_from,
            "first_arrival_after_gap": gap_to,
            "gap_s": gap_s,
        },
        "partitions": cfg.partitions,
        "sessions": len(sessions.placed),
    }
    return Dataset(chargers=chargers, readings=everything, truth=truth)


def write_dataset(ds: Dataset, out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "chargers.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["charger_id", "site_id", "rated_w", "partition"])
        w.writeheader()
        w.writerows(ds.chargers)
    with open(out / "readings.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(READING_FIELDS))
        w.writeheader()
        w.writerows(ds.readings)
    (out / "truth.json").write_text(json.dumps(ds.truth, indent=2, sort_keys=True) + "\n")


def load_dataset(path: Path) -> Dataset:
    int_cols = {"reading_seq", "event_ts", "interval_s", "energy_wh", "arrival_ts", "copy"}
    with open(path / "chargers.csv", newline="") as fh:
        chargers = [
            {**row, "rated_w": int(row["rated_w"]), "partition": int(row["partition"])}
            for row in csv.DictReader(fh)
        ]
    with open(path / "readings.csv", newline="") as fh:
        readings = [
            {k: (int(v) if k in int_cols else v) for k, v in row.items()}
            for row in csv.DictReader(fh)
        ]
    truth = json.loads((path / "truth.json").read_text())
    return Dataset(chargers=chargers, readings=readings, truth=truth)


def payload_of(r: dict[str, Any]) -> dict[str, Any]:
    """The part of a reading a producer puts on the wire (no ground-truth flags)."""
    return {
        "charger_id": r["charger_id"],
        "site_id": r["site_id"],
        "session_id": r["session_id"],
        "reading_seq": r["reading_seq"],
        "interval_s": r["interval_s"],
        "energy_wh": r["energy_wh"],
        "arrival_ts": r["arrival_ts"],
    }


def produce_to_log(ds: Dataset, log) -> int:
    """Append every reading to the log in arrival order, keyed by charger."""
    entries = [(r["charger_id"], r["event_ts"], payload_of(r)) for r in ds.readings]
    log.append_many(entries)
    return len(entries)
