# Dossier d'architecture & resilience — Chaine du froid (J4 / J)

## 1. Schema reel du pipeline
- **Producteur (`producer.py`)** : envoie des evenements capteurs et donnees de reference vers Kafka selon les scenarios (`S1` nominal, `S2` charge elevee, `S3` configuration modifiee).
- **Ingestion & Medallion (`pipeline.py`, Spark Structured Streaming `local[2]`)** :
  - **Bronze (`output/bronze`)** : ecriture des messages bruts en Parquet avec coordonnees Kafka (`topic`, `partition`, `offset`) et horodatage d'ingestion.
  - **Rejets (`output/rejects`)** : mise en quarantaine des enregistrements non conformes ou invalides plutot que suppression silencieuse.
  - **Silver (`output/silver`)** : nettoyage, typage, enrichissement et deduplication par `event_id` appuyee sur un *watermark* temporel (`event_time`).
  - **Gold (`output/gold` et `output/gold_sliding`)** : agregations metier par site (`S01` a `S04`) et fenetres temporelles (fenetres fixes de 20 s pour les snapshots/incidents et fenetres glissantes pour l'analyse continue).
- **Restitution & controle (`reconcile.py`, `analyse_gold.py`, `metrics_report.py`, `benchmark_helper.py`, `audit_integrity.py`, `dashboard.py`)** : reconciliation batch vs streaming, detection d'incidents persistants, synthese de performance, audit post-reprise et dashboard HTML (`reports/dashboard.html`).

## 2. Strategies d'etat, retention, replication et quorum
- **Strategies d'etat** :
  - *Silver* : etat de deduplication cle sur `event_id` borne par le *watermark* pour eviter la saturation memoire/disque.
  - *Gold* : etat par fenetre (`site_id`, `window_start`, `window_end`) purge apres expiration du *watermark* / *allowed lateness*.
  - *Incidents (`analyse_gold.py`)* : calcul deterministe a partir des fenetres Gold fixes ordonnees, avec `incident_id` stable et indicateur `open_at_snapshot`.
- **Environnement local** :
  - Broker Kafka unique (`projet_etudiant-kafka-1`), facteur de replication effectif de `1`, sans quorum multi-broker.
  - Retention locale dependante de l'espace disque du poste/conteneur.
- **Cible de production** :
  - Cluster Kafka multi-brokers (`replication.factor >= 3`, `min.insync.replicas >= 2`) avec quorum d'ecriture et retention configuree explicitement par topic (`retention.ms`, `retention.bytes` ou compaction).

## 3. Stockage durable, securite et supervision
- **Stockage durable** :
  - *Local* : repertoires `output/` et `checkpoints/` sur disque local (filtrage des fichiers `_temporary` et `_spark_metadata` lors des audits).
  - *Cible de production* : stockage objet durable et versionne (ex. S3 / MinIO gere) pour les couches de donnees et les checkpoints, avec separation stricte des environnements.
- **Securite (TLS / SASL / ACL)** :
  - *Local* : environnement de developpement local non durci.
  - *Cible de production* : chiffrement **TLS** en transit, authentification **SASL** (`SCRAM-SHA-512` ou `OAUTHBEARER`) et **ACL** par identite/topic/ressource (principe du moindre privilege).
- **Supervision** :
  - *Local* : logs/metriques JSONL, `reports/bench_s1..s3.{json,csv}`, `reports/benchmark_chart.svg`, `reports/integrity_audit.json` et `reports/dashboard.html`.
  - *Cible de production* : collecte continue vers Prometheus/Grafana (lag consommateur Kafka, duree de trigger vs intervalle, *event age* p95, taux de rejets, echecs de checkpoint) et alertes automatisees.

## 4. Objectifs RTO / RPO chiffres et motives
- **RPO cible = 0 evenement acquitte perdu** : motive par l'acquittement producteur/broker et la validation des commits dans les *checkpoints* Spark avant progression. Lors du test J4/H (~30 s d'arret Spark + relance a l'identique), l'audit a confirme `0` doublon sur Bronze (`29 926` lignes), Silver (`30 190` lignes), Gold fixe (`244` lignes) et Gold glissant (`179` lignes).
- **RTO cible < 60 s en local** (`< 120 s` en production) : couvre l'arret, le redemarrage du driver/session Spark et le rattrapage des micro-batches accumules pendant l'interruption.

## 5. Resultats non concluants et limites constatees
- **`matplotlib` absent sur l'hote Windows** : le trace direct via `matplotlib` a leve un `ModuleNotFoundError`; contourne par la generation d'un graphique vectoriel autonome `reports/benchmark_chart.svg` en Python standard.
- **Ecart initial sur `incidents_stability`** : un premier controle a compare un ancien `reports/incidents.json` (`20` incidents sur `131` fenetres) a un etat Gold enrichi (`236` fenetres / `36` incidents). Apres regeneration via `analyse_gold.py`, le recalcul a confirme `identical_ids: true` (`40` incidents).
- **Absence de haute disponibilite broker en local** : le broker Kafka unique ne permet pas de valider un basculement avec quorum en cas de perte d'un nœud Kafka.
