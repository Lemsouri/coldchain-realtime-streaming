import argparse
import json
from pathlib import Path
import pandas as pd

from analyse_gold import analyze_gold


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


def check_bronze(bronze_dir: Path) -> dict:
    df = load_committed_parquet(bronze_dir)
    if df.empty:
        return {"rows": 0, "duplicate_key_rows": 0, "ok": True}
    keys = ["topic", "partition", "offset"]
    missing = [k for k in keys if k not in df.columns]
    if missing:
        return {"rows": int(len(df)), "error": f"Colonnes manquantes: {missing}", "ok": False}
    dup_count = int(df.duplicated(subset=keys, keep=False).sum())
    return {
        "rows": int(len(df)),
        "duplicate_key_rows": dup_count,
        "ok": dup_count == 0,
    }


def check_gold_windows(gold_dir: Path) -> dict:
    df = load_committed_parquet(gold_dir)
    if df.empty:
        return {"rows": 0, "duplicate_key_rows": 0, "ok": True}
    keys = ["site_id", "window_start", "window_end"]
    missing = [k for k in keys if k not in df.columns]
    if missing:
        return {"rows": int(len(df)), "error": f"Colonnes manquantes: {missing}", "ok": False}
    dup_count = int(df.duplicated(subset=keys, keep=False).sum())
    return {
        "rows": int(len(df)),
        "duplicate_key_rows": dup_count,
        "ok": dup_count == 0,
    }


def check_silver_event_ids(silver_dir: Path) -> dict:
    df = load_committed_parquet(silver_dir)
    if df.empty:
        return {"rows": 0, "duplicate_event_id_rows": 0, "ok": True}
    if "event_id" not in df.columns:
        return {"rows": int(len(df)), "error": "Colonne event_id manquante", "ok": False}
    dup_count = int(df["event_id"].dropna().duplicated(keep=False).sum())
    return {
        "rows": int(len(df)),
        "duplicate_event_id_rows": dup_count,
        "ok": dup_count == 0,
    }


def check_incident_stability(gold_dir: Path, incidents_path: Path) -> dict:
    before_ids = []
    if incidents_path.exists():
        try:
            data = json.loads(incidents_path.read_text(encoding="utf-8"))
            before_ids = [item.get("incident_id") for item in data.get("incidents", [])]
        except Exception:
            before_ids = []

    tmp_latest = Path("reports/.audit_latest_tmp.json")
    tmp_inc = Path("reports/.audit_incidents_tmp.json")
    _, inc_payload = analyze_gold(
        gold_dir=gold_dir,
        latest_out=tmp_latest,
        incidents_out=tmp_inc,
    )
    after_ids = [item.get("incident_id") for item in inc_payload.get("incidents", [])]

    if tmp_latest.exists():
        tmp_latest.unlink()
    if tmp_inc.exists():
        tmp_inc.unlink()

    same_order_and_set = before_ids == after_ids
    return {
        "previous_count": len(before_ids),
        "recomputed_count": len(after_ids),
        "identical_ids": same_order_and_set,
        "ok": same_order_and_set,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit d'integrite Bronze / Silver / Gold / Incidents")
    parser.add_argument("--bronze-dir", default="output/bronze")
    parser.add_argument("--silver-dir", default="output/silver")
    parser.add_argument("--gold-dir", default="output/gold")
    parser.add_argument("--gold-sliding-dir", default="output/gold_sliding")
    parser.add_argument("--incidents-file", default="reports/incidents.json")
    parser.add_argument("--out-json", default="reports/integrity_audit.json")
    args = parser.parse_args()

    report = {
        "bronze": check_bronze(Path(args.bronze_dir)),
        "silver_event_id": check_silver_event_ids(Path(args.silver_dir)),
        "gold_fixed": check_gold_windows(Path(args.gold_dir)),
        "gold_sliding": check_gold_windows(Path(args.gold_sliding_dir)),
        "incidents_stability": check_incident_stability(
            Path(args.gold_dir),
            Path(args.incidents_file),
        ),
    }
    report["all_ok"] = all(v.get("ok") is True for v in report.values())

    out_path = Path(args.out_json)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
