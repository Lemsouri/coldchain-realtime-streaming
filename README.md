# ColdChain — Real-Time Data Engineering Pipeline (Kafka & Spark Structured Streaming)

Pipeline de **streaming temps réel** conçu pour surveiller la chaîne du froid sur **4 sites logistiques** (Bordeaux, Lyon, Lille, Nantes) à partir de flux IoT (**capteurs de température** et **portes**) ingérés via **Apache Kafka** et traités avec **Spark Structured Streaming** selon une architecture **Médaillon (Bronze / Rejects / Silver / Gold)**.

## Architecture & Flux

1. **Ingestion Kafka** (`coldchain.sensors`, `coldchain.doors`) avec limitation de débit par trigger et checkpoints Spark.
2. **Bronze** : stockage brut des événements Kafka (`topic`, `partition`, `offset`, `kafka_time`).
3. **Rejects** : isolation des messages JSON invalides ou hors schéma.
4. **Silver** : typage, enrichissement avec le référentiel des sites (`data/sites.csv`), dédoublonnage par `event_id`.
5. **Gold** : agrégations par **fenêtres fixes** et **fenêtres glissantes** par site, suivi d'incidents persistants (`OUVERT` / `CLOS`).
6. **Réconciliation (`src/reconcile.py`)** : audit global d'intégrité (`ALL_OK`), contrôle de doublons et stabilité des IDs d'incidents.

## Intégrité des couches & Résilience

Contrôles automatisés sur un snapshot complet :
- **Bronze** (`topic`, `partition`, `offset`) : `29 926` lignes, `0` doublon (`OK`)
- **Silver** (`event_id`) : `30 190` lignes, `0` doublon (`OK`)
- **Gold fixe** (`site_id`, `window`) : `244` lignes, `0` doublon (`OK`)
- **Gold glissant** (`site_id`, `window`) : `179` lignes, `0` doublon (`OK`)
- **Stabilité des IDs d'incidents** : `40` incidents (`prev=40`, `IDENTIQUE`)

## Benchmarks (S1 / S2 / S3)

Comparaison du **débit médian (rows/s)** et de la **latence de trigger médiane (ms)** sur 3 paliers de charge (`S1 : 15+5/s`, `S2 : 75+25/s`, `S3 : modif`) :
- **Bronze** : `43.8` → `193.3` → `148.4` rows/s (`2282.5` → `2589.0` → `3341.5` ms)
- **Rejects** : `22.7` → `142.2` → `111.6` rows/s (`4403.5` → `3515.5` → `4452.5` ms)
- **Silver** : `25.1` → `158.5` → `120.8` rows/s (`3978.0` → `3144.0` → `4114.0` ms)
- **Gold** : `19.7` → `81.3` → `96.6` rows/s (`5078.0` → `6562.0` → `7502.0` ms)

## Structure du dépôt

- `src/pipeline.py` — Pipeline Spark Structured Streaming (Kafka → Bronze / Rejects / Silver / Gold).
- `src/reconcile.py` — Script d'audit d'intégrité des couches et stabilité des incidents.
- `data/sites.csv` — Référentiel des 4 sites (`S01` à `S04`).
- `docs/architecture.md` — Dossier d'architecture détaillé.

## Rapports & Livrables

- [Dashboard opérationnel (PDF)](docs/Dashboard%20Operationnel%20%E2%80%94%20Chaine%20du%20Froid.pdf)
- [Benchmark Spark Structured Streaming (PDF)](docs/benchmark_chart.pdf)
- [Dashboard interactif (HTML)](docs/dashboard.html)
