# ColdChain — Real-Time Data Engineering Pipeline (Kafka & Spark Structured Streaming)

Pipeline de streaming temps réel conçu pour surveiller la chaîne du froid sur 4 sites logistiques (Bordeaux, Lyon, Lille, Nantes) à partir de flux IoT (capteurs de température et portes) ingérés via Apache Kafka et traités avec Spark Structured Streaming selon une architecture Médaillon (Bronze / Rejects / Silver / Gold).

## 1. Prérequis et environnement
- Docker Desktop actif avec le conteneur `projet_etudiant-lab-1` (et le broker Kafka associé).
- Python 3.x sur l'hôte (`pandas`, `numpy`, `pyarrow` pour les scripts d'analyse, d'audit et de dashboard).
- Dépendances listées dans `requirements.txt`.

## 2. Structure du dépôt
- `infra/compose.yaml` & `infra/Dockerfile` — Déploiement conteneurisé de l'environnement.
- `src/init_topics.py` & `src/producer.py` — Initialisation des topics et simulation du flux IoT Kafka.
- `src/pipeline.py` — Pipeline Spark Structured Streaming (Kafka → Bronze / Rejects / Silver / Gold).
- `src/audit_integrity.py` & `src/reconcile.py` — Contrôles d'intégrité, doublons et stabilité des incidents.
- `src/analyse_gold.py`, `src/metrics_report.py`, `src/dashboard.py` — Analyse Gold, métriques et génération du dashboard.
- `scripts/benchmark_helper.py` & `scripts/inspect_data.py` — Utilitaires de benchmark et d'inspection.
- `data/sites.csv` — Référentiel des 4 sites (`S01` à `S04`).
- `docs/architecture.md` — Dossier d'architecture détaillé.

## 3. Commandes d'exécution (aperçu)
- `docker compose -f infra/compose.yaml up -d`
- `python src/init_topics.py`
- `python src/producer.py`
- `python scripts/inspect_data.py`
- `python src/reconcile.py`
- `python src/analyse_gold.py --gold-dir .\output\gold`
- `python src/metrics_report.py`
- `python src/audit_integrity.py`
- `python src/dashboard.py`

## 4. Tableau de mesures (preuves)

### Benchmark Spark Structured Streaming (`S1` / `S2` / `S3`)
| Scénario | Débit médian Bronze (rows/s) | Débit médian Silver (rows/s) | Débit médian Gold (rows/s) | Trigger médian Bronze (ms) | Trigger médian Silver (ms) | Trigger médian Gold (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| S1 (15+5/s) | 43.8 | 25.1 | 19.7 | 2282.5 | 3978.0 | 5078.0 |
| S2 (75+25/s) | 193.3 | 158.5 | 81.3 | 2589.0 | 3144.0 | 6562.0 |
| S3 (modif) | 148.4 | 120.8 | 96.6 | 3341.5 | 4114.0 | 7502.0 |

### Audit d'intégrité post-reprise
| Contrôle | Lignes / Incidents | Doublons / Écart | Statut |
| --- | ---: | ---: | --- |
| `bronze` (`topic`, `partition`, `offset`) | 29 926 | 0 | `ok: true` |
| `silver_event_id` (`event_id`) | 30 190 | 0 | `ok: true` |
| `gold_fixed` (`site_id`, `window_start`, `window_end`) | 244 | 0 | `ok: true` |
| `gold_sliding` (`site_id`, `window_start`, `window_end`) | 179 | 0 | `ok: true` |
| `incidents_stability` (`40` incidents) | 40 | `identical_ids: true` | `ok: true` |

## 5. Rapports & Livrables
- [Dossier d'architecture](https://github.com/Lemsouri/coldchain-realtime-streaming/blob/main/docs/architecture.md)
- [Dashboard opérationnel (PDF)](https://github.com/Lemsouri/coldchain-realtime-streaming/blob/main/docs/Dashboard%20Operationnel%20%E2%80%94%20Chaine%20du%20Froid.pdf)
- [Benchmark Spark Structured Streaming (PDF)](https://github.com/Lemsouri/coldchain-realtime-streaming/blob/main/docs/benchmark_chart.pdf)
- [Dashboard interactif (HTML)](https://github.com/Lemsouri/coldchain-realtime-streaming/blob/main/docs/dashboard.html)
- Les volumes Kafka, `checkpoints/`, `output/` et fichiers volumineux sont exclus via `.gitignore`.
