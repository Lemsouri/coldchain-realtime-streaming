import argparse
import json
from pathlib import Path
import numpy as np
import pandas as pd


def load_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return rows


def silver_event_age_p95(silver_dir: Path, start_ts: pd.Timestamp, end_ts: pd.Timestamp) -> float | None:
    if not silver_dir.exists():
        return None
    files = [
        p for p in silver_dir.rglob("*.parquet")
        if "_temporary" not in p.parts and "_spark_metadata" not in p.parts
    ]
    if not files:
        return None
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    if df.empty or "event_time" not in df.columns:
        return None
    ts_col = "processed_at" if "processed_at" in df.columns else None
    if ts_col is None:
        return None
    proc = pd.to_datetime(df[ts_col], utc=True, errors="coerce")
    evt = pd.to_datetime(df["event_time"], utc=True, errors="coerce")
    mask = proc.notna() & evt.notna() & (proc >= start_ts) & (proc < end_ts)
    sub = df[mask]
    if sub.empty:
        return None
    ages_ms = (pd.to_datetime(sub[ts_col], utc=True) - pd.to_datetime(sub["event_time"], utc=True)).dt.total_seconds() * 1000.0
    return float(np.percentile(ages_ms.dropna(), 95)) if len(ages_ms.dropna()) else None


def inspect_phase(metrics_dir: Path, silver_dir: Path, start_iso: str, end_iso: str) -> dict:
    start_ts = pd.to_datetime(start_iso, utc=True)
    end_ts = pd.to_datetime(end_iso, utc=True)
    by_query = {}

    for p in sorted(metrics_dir.glob("*.jsonl")):
        qname = p.stem
        recs = load_jsonl(p)
        active = []
        last_watermark = None
        last_sources = None
        for r in recs:
            ts = pd.to_datetime(r.get("timestamp"), utc=True, errors="coerce")
            if pd.isna(ts) or ts < start_ts or ts >= end_ts:
                continue
            if r.get("eventTime") and isinstance(r["eventTime"], dict):
                wm = r["eventTime"].get("watermark")
                if wm:
                    last_watermark = wm
            if r.get("sources"):
                last_sources = r["sources"]
            num_in = int(r.get("numInputRows") or 0)
            if num_in > 0:
                active.append(r)

        trigs = [float(x["durationMs"]["triggerExecution"]) for x in active if (x.get("durationMs") or {}).get("triggerExecution") is not None]
        rates = [float(x["processedRowsPerSecond"]) for x in active if x.get("processedRowsPerSecond") is not None]
        rows_in = [int(x.get("numInputRows") or 0) for x in active]

        by_query[qname] = {
            "active_batches": len(active),
            "input_rows": int(sum(rows_in)),
            "median_rate_rows_s": float(np.median(rates)) if rates else None,
            "median_trigger_ms": float(np.median(trigs)) if trigs else None,
            "max_trigger_ms": float(np.max(trigs)) if trigs else None,
            "last_watermark": last_watermark,
            "last_sources": last_sources,
        }

    return {
        "window_utc": {"start": start_ts.isoformat(), "end": end_ts.isoformat()},
        "silver_event_age_p95_ms": silver_event_age_p95(silver_dir, start_ts, end_ts),
        "queries_independent": by_query,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--metrics-dir", default="metrics")
    ap.add_argument("--silver-dir", default="output/silver")
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    args = ap.parse_args()
    print(json.dumps(inspect_phase(Path(args.metrics_dir), Path(args.silver_dir), args.start, args.end), indent=2, default=str))


if __name__ == "__main__":
    main()
