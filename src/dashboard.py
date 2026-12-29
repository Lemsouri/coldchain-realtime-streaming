import argparse
import html
import json
from pathlib import Path


def read_json_safe(path: Path, default: dict) -> dict:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def build_dashboard(reports_dir: Path, out_html: Path) -> Path:
    latest = read_json_safe(reports_dir / "latest_gold.json", {"sites": []})
    incidents_data = read_json_safe(reports_dir / "incidents.json", {"incidents": []})
    integrity = read_json_safe(reports_dir / "integrity_audit.json", {})

    sites = latest.get("sites", [])
    incidents = incidents_data.get("incidents", [])
    open_incidents = [i for i in incidents if i.get("open_at_snapshot")]

    # Cartes des 4 sites
    site_cards = []
    for s in sites:
        status = str(s.get("status", "UNKNOWN"))
        badge_color = {
            "OK": "#16a34a",
            "WARNING": "#d97706",
            "CRITICAL": "#dc2626",
            "NO_SENSOR": "#6b7280",
        }.get(status, "#374151")

        site_cards.append(f"""
        <div class="card">
          <div class="card-top">
            <div>
              <div class="site-id">{html.escape(str(s.get("site_id", "")))} — {html.escape(str(s.get("city", "")))}</div>
              <div class="meta">Fenetre : {html.escape(str(s.get("window_start", "")))} → {html.escape(str(s.get("window_end", "")))}</div>
            </div>
            <span class="badge" style="background:{badge_color};">{html.escape(status)}</span>
          </div>
          <div class="kpis">
            <div><span class="k-label">Temp. moy.</span><span class="k-val">{float(s.get("avg_temp_c") or 0):.2f} °C</span></div>
            <div><span class="k-label">Temp. max.</span><span class="k-val">{float(s.get("max_temp_c") or 0):.2f} °C</span></div>
            <div><span class="k-label">Alertes</span><span class="k-val">{int(s.get("alerts") or 0)}</span></div>
            <div><span class="k-label">Portes</span><span class="k-val">{int(s.get("door_opens") or 0)}</span></div>
            <div><span class="k-label">Capteurs</span><span class="k-val">{int(s.get("sensor_count") or 0)}</span></div>
            <div><span class="k-label">Events</span><span class="k-val">{int(s.get("events") or 0)}</span></div>
          </div>
        </div>
        """)

    # Lignes incidents (les 15 plus recents en haut)
    inc_rows = []
    for inc in reversed(incidents[-15:]):
        is_open = bool(inc.get("open_at_snapshot"))
        state_txt = "OUVERT" if is_open else "CLOS"
        state_col = "#dc2626" if is_open else "#4b5563"
        inc_rows.append(f"""
        <tr>
          <td><code>{html.escape(str(inc.get("incident_id", "")))}</code></td>
          <td><strong>{html.escape(str(inc.get("site_id", "")))}</strong></td>
          <td>{html.escape(str(inc.get("start", "")))}</td>
          <td>{html.escape(str(inc.get("end", "")))}</td>
          <td>{int(inc.get("windows") or 0)}</td>
          <td>{int(inc.get("alerts") or 0)}</td>
          <td><span class="pill" style="background:{state_col};">{state_txt}</span></td>
        </tr>
        """)

    # Resume integrite
    checks = [
        ("Bronze (topic, partition, offset)", integrity.get("bronze", {}), "duplicate_key_rows"),
        ("Silver (event_id)", integrity.get("silver_event_id", {}), "duplicate_event_id_rows"),
        ("Gold fixe (site_id, window)", integrity.get("gold_fixed", {}), "duplicate_key_rows"),
        ("Gold glissant (site_id, window)", integrity.get("gold_sliding", {}), "duplicate_key_rows"),
    ]
    integ_rows = []
    for label, info, dup_key in checks:
        ok = bool(info.get("ok"))
        integ_rows.append(f"""
        <tr>
          <td>{html.escape(label)}</td>
          <td>{int(info.get("rows") or 0)}</td>
          <td>{int(info.get(dup_key) or 0)}</td>
          <td><span class="pill" style="background:{"#16a34a" if ok else "#dc2626"};">{"OK" if ok else "KO"}</span></td>
        </tr>
        """)

    inc_stab = integrity.get("incidents_stability", {})
    stab_ok = bool(inc_stab.get("ok"))
    integ_rows.append(f"""
      <tr>
        <td>Stabilite IDs incidents</td>
        <td>{int(inc_stab.get("recomputed_count") or 0)}</td>
        <td>prev={int(inc_stab.get("previous_count") or 0)}</td>
        <td><span class="pill" style="background:{"#16a34a" if stab_ok else "#dc2626"};">{"IDENTIQUE" if stab_ok else "DIFF"}</span></td>
      </tr>
    """)

    # Graphique SVG embarque ou lien
    svg_path = reports_dir / "benchmark_chart.svg"
    if svg_path.exists():
        svg_block = svg_path.read_text(encoding="utf-8")
    else:
        svg_block = "<p class='meta'>Graphique benchmark_chart.svg non trouve.</p>"

    all_ok = bool(integrity.get("all_ok"))
    gen_at = html.escape(str(latest.get("generated_at_utc", "")))

    html_doc = f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="utf-8" />
  <title>Dashboard Operationnel — Chaine du Froid</title>
  <style>
    body {{ font-family: Arial, sans-serif; margin: 24px; background: #f3f4f6; color: #111827; }}
    h1 {{ margin: 0 0 6px 0; font-size: 22px; }}
    h2 {{ margin: 26px 0 12px 0; font-size: 16px; border-bottom: 1px solid #d1d5db; padding-bottom: 6px; }}
    .meta {{ font-size: 12px; color: #6b7280; }}
    .banner {{ padding: 10px 14px; border-radius: 8px; margin: 12px 0 20px 0; font-weight: bold;
              background: {"#dcfce7" if all_ok else "#fee2e2"}; color: {"#166534" if all_ok else "#991b1b"}; }}
    .grid-4 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 14px; }}
    .card {{ background: #ffffff; border-radius: 10px; padding: 14px; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }}
    .card-top {{ display: flex; justify-content: space-between; align-items: flex-start; gap: 8px; margin-bottom: 12px; }}
    .site-id {{ font-weight: bold; font-size: 15px; }}
    .badge {{ color: #fff; font-size: 11px; font-weight: bold; padding: 4px 8px; border-radius: 999px; }}
    .pill {{ color: #fff; font-size: 11px; font-weight: bold; padding: 2px 8px; border-radius: 999px; }}
    .kpis {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; font-size: 12px; }}
    .kpis > div {{ background: #f9fafb; padding: 6px 8px; border-radius: 6px; }}
    .k-label {{ display: block; color: #6b7280; font-size: 11px; }}
    .k-val {{ font-weight: bold; font-size: 13px; }}
    table {{ width: 100%; border-collapse: collapse; background: #fff; border-radius: 10px; overflow: hidden; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }}
    th, td {{ padding: 8px 10px; text-align: left; border-bottom: 1px solid #e5e7eb; font-size: 12px; }}
    th {{ background: #f9fafb; font-weight: bold; }}
    .svg-box {{ background: #fff; padding: 12px; border-radius: 10px; box-shadow: 0 1px 3px rgba(0,0,0,0.08); overflow-x: auto; }}
  </style>
</head>
<body>
  <h1>Dashboard Operationnel — Surveillance Chaine du Froid</h1>
  <div class="meta">Dernier snapshot Gold : {gen_at} | Incidents totaux : {len(incidents)} (dont {len(open_incidents)} ouverts)</div>
  <div class="banner">Audit global d'integrite : {"TOUS LES CONTROLES PASSES (ALL_OK)" if all_ok else "ATTENTION — VERIFIER L'AUDIT"}</div>

  <h2>1. Etat courant par site (Gold fixe)</h2>
  <div class="grid-4">
    {"".join(site_cards) if site_cards else "<p class='meta'>Aucune donnee Gold disponible.</p>"}
  </div>

  <h2>2. Incidents persistants (15 plus recents)</h2>
  <table>
    <thead>
      <tr><th>ID Incident</th><th>Site</th><th>Debut</th><th>Fin</th><th>Fenetres</th><th>Alertes</th><th>Etat</th></tr>
    </thead>
    <tbody>
      {"".join(inc_rows) if inc_rows else "<tr><td colspan='7'>Aucun incident detecte.</td></tr>"}
    </tbody>
  </table>

  <h2>3. Integrite des couches & resilience</h2>
  <table>
    <thead>
      <tr><th>Couche / Controle</th><th>Lignes / Count</th><th>Doublons / Ref</th><th>Statut</th></tr>
    </thead>
    <tbody>
      {"".join(integ_rows)}
    </tbody>
  </table>

  <h2>4. Benchmark de performance (S1 / S2 / S3)</h2>
  <div class="svg-box">
    {svg_block}
  </div>
</body>
</html>
"""
    out_html.parent.mkdir(parents=True, exist_ok=True)
    out_html.write_text(html_doc, encoding="utf-8")
    return out_html


def main() -> None:
    parser = argparse.ArgumentParser(description="Genere le dashboard HTML operationnel")
    parser.add_argument("--reports-dir", default="reports")
    parser.add_argument("--out-html", default="reports/dashboard.html")
    args = parser.parse_args()

    out = build_dashboard(Path(args.reports_dir), Path(args.out_html))
    print(f"Dashboard genere : {out}")


if __name__ == "__main__":
    main()
