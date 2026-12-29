import argparse
import json
from pathlib import Path
import numpy as np
import pandas as pd


def load_metrics_jsonl(metrics_dir: Path) -> list[dict]:
    records = []
    if not metrics_dir.exists():
        return records
    for path in sorted(metrics_dir.glob("*.jsonl")):
        query_name = path.stem.replace(".jsonl", "")
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                obj["_query_file"] = obj.get("name") or query_name
                records.append(obj)
    return records


def summarize_metrics(
    metrics_dir: Path,
    start_utc: pd.Timestamp | None,
    end_utc: pd.Timestamp | None,
    out_json: Path,
    out_csv: Path,
) -> dict:
    raw = load_metrics_jsonl(metrics_dir)
    rows = []

    for rec in raw:
        ts_raw = rec.get("timestamp")
        ts = pd.to_datetime(ts_raw, utc=True, errors="coerce") if ts_raw else pd.NaT
        if start_utc is not None and (pd.isna(ts) or ts < start_utc):
            continue
        if end_utc is not None and (pd.isna(ts) or ts >= end_utc):
            continue

        num_in = rec.get("numInputRows")
        try:
            num_in_val = int(num_in) if num_in is not None else 0
        except (TypeError, ValueError):
            num_in_val = 0

        if num_in_val <= 0:
            continue

        rate_raw = rec.get("processedRowsPerSecond")
        try:
            rate_val = float(rate_raw) if rate_raw is not None else np.nan
        except (TypeError, ValueError):
            rate_val = np.nan

        dur_map = rec.get("durationMs") or {}
        trig_raw = dur_map.get("triggerExecution")
        try:
            trig_val = float(trig_raw) if trig_raw is not None else np.nan
        except (TypeError, ValueError):
            trig_val = np.nan

        state_ops = rec.get("stateOperators") or []
        state_rows = 0
        state_mem_bytes = 0
        for op in state_ops:
            if not isinstance(op, dict):
                continue
            try:
                state_rows += int(op.get("numRowsTotal") or 0)
            except (TypeError, ValueError):
                pass
            try:
                state_mem_bytes += int(op.get("memoryUsedBytes") or 0)
            except (TypeError, ValueError):
                pass

        rows.append(
            {
                "query": rec.get("name") or rec.get("_query_file"),
                "timestamp": ts,
                "numInputRows": num_in_val,
                "processedRowsPerSecond": rate_val,
                "triggerExecutionMs": trig_val,
                "stateRowsTotal": state_rows,
                "stateMemoryBytes": state_mem_bytes,
                "hasStateOperators": len(state_ops) > 0,
            }
        )

    df = pd.DataFrame(rows)
    summaries = []

    if not df.empty:
        for query, g in df.groupby("query", sort=True):
            trig_s = g["triggerExecutionMs"].dropna()
            rate_s = g["processedRowsPerSecond"].dropna()
            summaries.append(
                {
                    "query": query,
                    "active_batches": int(len(g)),
                    "total_input_rows": int(g["numInputRows"].sum()),
                    "median_processed_rows_per_sec": float(np.median(rate_s)) if len(rate_s) else None,
                    "median_trigger_ms": float(np.median(trig_s)) if len(trig_s) else None,
                    "max_trigger_ms": float(np.max(trig_s)) if len(trig_s) else None,
                    "max_state_rows_total": int(g["stateRowsTotal"].max()) if g["hasStateOperators"].any() else None,
                    "max_state_memory_bytes": int(g["stateMemoryBytes"].max()) if g["hasStateOperators"].any() else None,
                }
            )

    payload = {
        "window_utc": {
            "start": start_utc.isoformat() if start_utc is not None else None,
            "end": end_utc.isoformat() if end_utc is not None else None,
        },
        "queries": summaries,
    }

    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    pd.DataFrame(summaries).to_csv(out_csv, index=False)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="Synthese des metriques Spark Structured Streaming")
    parser.add_argument("--metrics-dir", default="metrics")
    parser.add_argument("--start", default=None, help="Borne debut UTC (incluse)")
    parser.add_argument("--end", default=None, help="Borne fin UTC (excluse)")
    parser.add_argument("--out-json", default="reports/metrics_summary.json")
    parser.add_argument("--out-csv", default="reports/metrics_summary.csv")
    args = parser.parse_args()

    start_ts = pd.to_datetime(args.start, utc=True) if args.start else None
    end_ts = pd.to_datetime(args.end, utc=True) if args.end else None

    res = summarize_metrics(
        metrics_dir=Path(args.metrics_dir),
        start_utc=start_ts,
        end_utc=end_ts,
        out_json=Path(args.out_json),
        out_csv=Path(args.out_csv),
    )
    print(json.dumps(res, indent=2, default=str))


if __name__ == "__main__":
    main()
