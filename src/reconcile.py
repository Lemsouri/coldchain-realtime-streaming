import argparse
import json
from pathlib import Path
import pandas as pd

GOLD_FIXED_COLS = [
    "events",
    "sensor_count",
    "avg_temp_c",
    "max_temp_c",
    "door_opens",
    "alerts",
]


def load_committed_parquet(folder: Path, exclude_spark_meta: bool = True) -> pd.DataFrame:
    if not folder.exists():
        return pd.DataFrame()
    files = []
    for p in folder.rglob("*.parquet"):
        parts = set(p.parts)
        if "_temporary" in parts:
            continue
        if exclude_spark_meta and "_spark_metadata" in parts:
            continue
        files.append(p)
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def compute_batch_gold_fixed(silver_df: pd.DataFrame, window_seconds: int = 20) -> pd.DataFrame:
    if silver_df.empty:
        return pd.DataFrame(
            columns=["site_id", "city", "window_start", "window_end"] + GOLD_FIXED_COLS
        )

    df = silver_df.copy()
    ts = pd.to_datetime(df["event_time"], utc=True)
    epoch_s = (ts - pd.Timestamp("1970-01-01T00:00:00Z")).dt.total_seconds().astype("int64")
    win_start_s = (epoch_s // window_seconds) * window_seconds
    win_end_s = win_start_s + window_seconds

    df["window_start"] = pd.to_datetime(win_start_s, unit="s", utc=True)
    df["window_end"] = pd.to_datetime(win_end_s, unit="s", utc=True)

    temp_present = df["temp_c"].notna()
    df["valid_temp"] = df["temp_c"].where(temp_present)
    df["door_open_true"] = df["door_open"].fillna(False).astype(bool)
    df["alert_true"] = df["alert"].fillna(False).astype(bool)

    grouped = (
        df.groupby(["site_id", "city", "window_start", "window_end"], dropna=False, as_index=False)
        .agg(
            events=("event_id", "count"),
            sensor_count=("valid_temp", "count"),
            avg_temp_c=("valid_temp", "mean"),
            max_temp_c=("valid_temp", "max"),
            door_opens=("door_open_true", "sum"),
            alerts=("alert_true", "sum"),
        )
    )
    grouped["events"] = grouped["events"].astype("int64")
    grouped["sensor_count"] = grouped["sensor_count"].astype("int64")
    grouped["door_opens"] = grouped["door_opens"].astype("int64")
    grouped["alerts"] = grouped["alerts"].astype("int64")
    return grouped


def reconcile(
    silver_dir: Path,
    gold_fixed_dir: Path,
    out_json: Path,
    out_csv: Path,
    exclude_spark_meta: bool = True,
    tol: float = 1e-6,
) -> dict:
    silver_df = load_committed_parquet(silver_dir, exclude_spark_meta=exclude_spark_meta)
    gold_df = load_committed_parquet(gold_fixed_dir, exclude_spark_meta=True)

    batch_df = compute_batch_gold_fixed(silver_df)

    if not gold_df.empty:
        gold_df["window_start"] = pd.to_datetime(gold_df["window_start"], utc=True)
        gold_df["window_end"] = pd.to_datetime(gold_df["window_end"], utc=True)

    finalized_keys = (
        gold_df[["site_id", "window_start", "window_end"]].drop_duplicates()
        if not gold_df.empty
        else pd.DataFrame(columns=["site_id", "window_start", "window_end"])
    )

    gold_fin = finalized_keys.merge(gold_df, on=["site_id", "window_start", "window_end"], how="left")
    batch_fin = finalized_keys.merge(batch_df, on=["site_id", "window_start", "window_end"], how="left")

    merged = pd.merge(
        gold_fin,
        batch_fin,
        on=["site_id", "window_start", "window_end"],
        suffixes=("_gold", "_batch"),
        how="outer",
    )

    diffs = []
    for _, row in merged.iterrows():
        col_diffs = {}
        for col in GOLD_FIXED_COLS:
            g_val = row.get(f"{col}_gold")
            b_val = row.get(f"{col}_batch")
            g_na = pd.isna(g_val)
            b_na = pd.isna(b_val)
            if g_na and b_na:
                continue
            if g_na != b_na:
                col_diffs[col] = {"gold": None if g_na else g_val, "batch": None if b_na else b_val}
            elif isinstance(g_val, (float, int)) and isinstance(b_val, (float, int)):
                if abs(float(g_val) - float(b_val)) > tol:
                    col_diffs[col] = {"gold": float(g_val), "batch": float(b_val)}
            elif g_val != b_val:
                col_diffs[col] = {"gold": g_val, "batch": b_val}

        if col_diffs:
            diffs.append(
                {
                    "site_id": row["site_id"],
                    "window_start": row["window_start"].isoformat() if pd.notna(row["window_start"]) else None,
                    "window_end": row["window_end"].isoformat() if pd.notna(row["window_end"]) else None,
                    "diffs": col_diffs,
                }
            )

    report = {
        "finalized_windows_compared": int(len(finalized_keys)),
        "windows_with_differences": int(len(diffs)),
        "differences": diffs,
    }

    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    csv_rows = []
    for item in diffs:
        for col, vals in item["diffs"].items():
            csv_rows.append(
                {
                    "site_id": item["site_id"],
                    "window_start": item["window_start"],
                    "window_end": item["window_end"],
                    "column": col,
                    "gold_value": vals["gold"],
                    "batch_value": vals["batch"],
                }
            )
    pd.DataFrame(csv_rows).to_csv(out_csv, index=False)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Reconciliation Gold fixe vs recalcul batch Silver")
    parser.add_argument("--silver-dir", required=True)
    parser.add_argument("--gold-dir", required=True)
    parser.add_argument("--out-json", default="reports/reconcile_baseline.json")
    parser.add_argument("--out-csv", default="reports/reconcile_baseline.csv")
    parser.add_argument("--include-spark-meta", action="store_true")
    args = parser.parse_args()

    res = reconcile(
        silver_dir=Path(args.silver_dir),
        gold_fixed_dir=Path(args.gold_dir),
        out_json=Path(args.out_json),
        out_csv=Path(args.out_csv),
        exclude_spark_meta=not args.include_spark_meta,
    )
    print(json.dumps(res, indent=2, default=str))


if __name__ == "__main__":
    main()
