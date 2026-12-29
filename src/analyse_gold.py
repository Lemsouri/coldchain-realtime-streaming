import argparse
import hashlib
import json
from pathlib import Path
import pandas as pd


def load_committed_parquet(folder: Path) -> pd.DataFrame:
    if not folder.exists():
        return pd.DataFrame()
    files = []
    for p in folder.rglob("*.parquet"):
        parts = set(p.parts)
        if "_temporary" in parts or "_spark_metadata" in parts:
            continue
        files.append(p)
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def classify_window(row: pd.Series) -> str:
    sensor_count = int(row.get("sensor_count") or 0)
    alerts = int(row.get("alerts") or 0)
    door_opens = int(row.get("door_opens") or 0)
    if sensor_count == 0:
        return "NO_SENSOR"
    if alerts >= 2 and door_opens >= 1:
        return "CRITICAL"
    if alerts >= 1:
        return "WARNING"
    return "OK"


def make_incident_id(site_id: str, start_iso: str) -> str:
    digest = hashlib.sha1(f"{site_id}|{start_iso}".encode("utf-8")).hexdigest()[:12]
    return f"inc_{site_id}_{digest}"


def write_json_atomic(target: Path, payload: dict) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(target.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    tmp_path.replace(target)


def analyze_gold(
    gold_dir: Path,
    latest_out: Path,
    incidents_out: Path,
    max_window_end: pd.Timestamp | None = None,
) -> tuple[dict, dict]:
    df = load_committed_parquet(gold_dir)
    if df.empty:
        latest_payload = {"generated_at_utc": pd.Timestamp.now(tz="UTC").isoformat(), "sites": []}
        incidents_payload = {"generated_at_utc": pd.Timestamp.now(tz="UTC").isoformat(), "incidents": []}
        write_json_atomic(latest_out, latest_payload)
        write_json_atomic(incidents_out, incidents_payload)
        return latest_payload, incidents_payload

    df = df.copy()
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    df["window_end"] = pd.to_datetime(df["window_end"], utc=True)

    if max_window_end is not None:
        df = df[df["window_end"] <= max_window_end]

    df = (
        df.sort_values(["site_id", "window_start", "window_end"])
        .drop_duplicates(subset=["site_id", "window_start", "window_end"], keep="last")
        .reset_index(drop=True)
    )

    df["status"] = df.apply(classify_window, axis=1)

    latest_sites = []
    incidents = []

    for site_id, g in df.groupby("site_id", sort=True):
        g = g.sort_values(["window_start", "window_end"]).reset_index(drop=True)
        last_row = g.iloc[-1]
        latest_sites.append(
            {
                "site_id": site_id,
                "city": last_row.get("city"),
                "window_start": last_row["window_start"].isoformat(),
                "window_end": last_row["window_end"].isoformat(),
                "status": last_row["status"],
                "events": int(last_row.get("events") or 0),
                "sensor_count": int(last_row.get("sensor_count") or 0),
                "avg_temp_c": None if pd.isna(last_row.get("avg_temp_c")) else float(last_row["avg_temp_c"]),
                "max_temp_c": None if pd.isna(last_row.get("max_temp_c")) else float(last_row["max_temp_c"]),
                "door_opens": int(last_row.get("door_opens") or 0),
                "alerts": int(last_row.get("alerts") or 0),
            }
        )

        run: list[pd.Series] = []

        def flush_run(current_run: list[pd.Series]) -> None:
            if len(current_run) >= 2:
                start_ts = current_run[0]["window_start"]
                end_ts = current_run[-1]["window_end"]
                start_iso = start_ts.isoformat()
                end_iso = end_ts.isoformat()
                total_alerts = int(sum(int(r.get("alerts") or 0) for r in current_run))
                is_open = bool(end_ts == last_row["window_end"])
                incidents.append(
                    {
                        "incident_id": make_incident_id(str(site_id), start_iso),
                        "site_id": site_id,
                        "start": start_iso,
                        "end": end_iso,
                        "windows": len(current_run),
                        "alerts": total_alerts,
                        "open_at_snapshot": is_open,
                        "statuses": [r["status"] for r in current_run],
                    }
                )

        for _, r in g.iterrows():
            is_risk = r["status"] in ("WARNING", "CRITICAL")
            if not is_risk:
                flush_run(run)
                run = []
                continue

            if not run:
                run = [r]
            else:
                prev = run[-1]
                if r["window_start"] == prev["window_end"]:
                    run.append(r)
                else:
                    flush_run(run)
                    run = [r]

        flush_run(run)

    latest_payload = {
        "generated_at_utc": pd.Timestamp.now(tz="UTC").isoformat(),
        "sites": latest_sites,
    }
    incidents_payload = {
        "generated_at_utc": pd.Timestamp.now(tz="UTC").isoformat(),
        "incidents": incidents,
    }

    write_json_atomic(latest_out, latest_payload)
    write_json_atomic(incidents_out, incidents_payload)
    return latest_payload, incidents_payload


def main() -> None:
    parser = argparse.ArgumentParser(description="Analyse Gold fixe : vue latest et incidents persistants")
    parser.add_argument("--gold-dir", default="output/gold")
    parser.add_argument("--latest-out", default="reports/latest_gold.json")
    parser.add_argument("--incidents-out", default="reports/incidents.json")
    parser.add_argument("--max-window-end", default=None, help="Borne ISO UTC max pour window_end")
    args = parser.parse_args()

    max_end = pd.to_datetime(args.max_window_end, utc=True) if args.max_window_end else None
    latest_p, inc_p = analyze_gold(
        gold_dir=Path(args.gold_dir),
        latest_out=Path(args.latest_out),
        incidents_out=Path(args.incidents_out),
        max_window_end=max_end,
    )
    print("=== LATEST GOLD ===")
    print(json.dumps(latest_p, indent=2, default=str))
    print("=== INCIDENTS ===")
    print(json.dumps(inc_p, indent=2, default=str))


if __name__ == "__main__":
    main()
