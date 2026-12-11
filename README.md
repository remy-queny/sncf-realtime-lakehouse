# SNCF Real-Time Lakehouse

Pipeline Data Engineering local de bout en bout qui collecte les retards ferroviaires SNCF en temps réel (**GTFS-RT / Protobuf**), les ingère via **Apache Kafka**, les transforme dans un **Lakehouse Delta Lake (Bronze / Silver / Gold)** avec **PySpark Structured Streaming**, puis publie des agrégats fiabilisés dans **PostgreSQL** pour la restitution BI dans **Tableau Desktop**.

Entièrement reproductible en local (Docker Compose + Java 17 + Python 3.12), sans dépendance cloud, et dimensionné pour fonctionner sur un Mac à **8 Go de RAM**.

---

## 1. Problématique

Exploiter les données temps réel du réseau ferroviaire SNCF pose plusieurs défis concrets d’ingénierie des données :

- **Format source binaire et bruité** : le flux officiel `GTFS-RT Trip Updates` est diffusé en **Protobuf** et mélange courses planifiées (`SCHEDULED`), ajoutées (`ADDED`), annulées (`CANCELED`) et arrêts sautés (`SKIPPED`). Un instantané contient plus de **11 000 à 17 000** mises à jour d’arrêt.
- **Données brutes non exploitables directement en BI** : les identifiants de courses et d’arrêts doivent être croisés avec le référentiel **GTFS statique** (`trips.txt`, `routes.txt`, `stops.txt`) pour obtenir des noms de lignes et de gares lisibles.
- **Risque de doublons et d’incohérences** : des instantanés peuvent être collectés ou republiés plusieurs fois, des événements peuvent être corrompus, et des agrégats BI calculés pendant une écriture streaming risquent de diverger entre deux tables.
- **Besoin de fraîcheur sans exploser les ressources** : comment disposer de données fraîches en continu (quelques minutes après la publication SNCF) tout en conservant un mode d’exécution à la demande et une consommation compatible avec une machine locale ?

### Ce que le projet résout

Le projet met en place une chaîne **découplée, incrémentale, idempotente et observable** :
1. **Normalisation stricte en amont** (Java 17) avec identifiant déterministe et registre local anti-republication.
2. **Architecture Médaillon sur Delta Lake** (Bronze immuable, Silver validée/dédupliquée/enrichie avec table de rejets, Gold calculée sur instantané Silver figé).
3. **Qualité bloquante** avant toute publication analytique et **serving PostgreSQL isolé** en lecture seule pour Tableau Desktop.

---

## 2. Architecture

```mermaid
flowchart LR
    SNCF["API SNCF GTFS-RT (Protobuf)\n+ GTFS statique (CSV)"] --> JAVA["Collecteur & Producteur Java 17\nDécodage, filtrage, event_id\nRegistre SHA-256"]
    JAVA --> KAFKA["Apache Kafka 4.1.0 (KRaft)\nTopics isolés, clé = trip_id"]
    KAFKA --> BRONZE["Delta Bronze (PySpark)\nJSON brut + métadonnées Kafka"]
    BRONZE --> SILVER["Delta Silver (PySpark)\nValidation, rejets, dedup 1j\nEnrichissement GTFS + Quality Gates"]
    SILVER --> GOLD["Delta Gold (PySpark)\nSnapshot figé (versionAsOf)\nLigne/15 min & Arrêt/jour"]
    GOLD --> PG["PostgreSQL 17\nUpsert idempotent par schéma"]
    PG --> BI["Tableau Desktop\nRôle lecture seule sncf_tableau_ro"]
```

### Couches du Lakehouse

| Couche | Rôle | Garanties principales |
|---|---|---|
| **Bronze** | Stockage brut append-only (`payload_json` + topic, partition, offset, timestamp Kafka) | Immuable et rejouable sans perdre la donnée source |
| **Silver** | Parsing tolérant, déduplication bornée (`watermark` 1 jour), enrichissement GTFS, table `rejected_events` | Les messages invalides sont isolés avec motif et offset ; 4 *quality gates* bloquent Gold en cas d’anomalie |
| **Gold** | Agrégats analytiques (`delay_by_line_15min`, `station_delay_daily`) | Lecture d’une unique version Silver via `versionAsOf` + réconciliation stricte des volumes |
| **Serving** | Publication dans PostgreSQL (`INSERT ... ON CONFLICT DO UPDATE`) | Isolation stricte des schémas (`public`, `sncf_real`, `sncf_active_test`) + retries exponentiels sur erreurs transitoires |

### Un seul code Spark pour deux modes d’exécution

Grâce à `spark/src/jobs/streaming_config.py`, les mêmes jobs PySpark Structured Streaming fonctionnent dans deux modes :
- **Mode à la demande (`availableNow=True`)** : traite tout le backlog Kafka avec checkpoints puis s’arrête proprement pour libérer la mémoire.
- **Mode actif supervisé (`processingTime`)** : collecte SNCF périodique, normalisation, publication Kafka, micro-batches Bronze/Silver et rafraîchissement Gold/PostgreSQL lancés ensemble et arrêtables proprement par `Ctrl+C`.

---

## 3. Stack technique

| Domaine | Outils | Pourquoi ce choix |
|---|---|---|
| **Infrastructure** | Docker Compose (`kafka`, `kafka-ui`, `postgres`) | Reproductible en une commande, ports confinés à `127.0.0.1`, aucun service cloud payant |
| **Ingestion & Producteur** | Java 17, Maven, `gtfs-realtime-bindings`, Jackson, `kafka-clients` | Client HTTP natif Java, typage fort Protobuf/Kafka à la compilation, rapide sur >11 000 événements/instantané |
| **Streaming** | Apache Kafka 4.1.0 (KRaft) | Journal d’événements rejouable par offsets, sans ZooKeeper (économie de RAM) |
| **Lakehouse** | PySpark 3.5.3 + Delta Lake 3.2.0 | Moteur unifié batch/streaming + transactions ACID et Time Travel (`versionAsOf`) sans catalogue externe lourd |
| **Serving & BI** | PostgreSQL 17 (`alpine`), `psycopg` 3, Tableau Desktop | Couche relationnelle légère avec isolation par schémas et rôle lecture seule (`sncf_tableau_ro`) |
| **Supervision & Qualité** | Python 3.12, JUnit 5, `pytest`, `ruff`, GitHub Actions | Orchestration locale légère, 407 tests automatisés, CI intégrée au dépôt |

---

## 4. Ce qui a été implémenté

### Ingestion contrôlée & normalisation (Java 17 + Python)
- **Décodage GTFS-RT & filtrage métier** (`GtfsRealtimeHttpDownloader`, `GtfsStopEventMapper`) : conserve uniquement les courses/arrêts `SCHEDULED`, priorise l’arrivée puis le départ, reconstitue `scheduled_timestamp = time - delay` et préserve les avances (`delay_seconds < 0`) comme les retards nuls (`0`).
- **Séparation `event_id` / clé Kafka** : `event_id` est un UUID déterministe (`UUID.nameUUIDFromBytes`, sans `ingested_at`) pour la déduplication ; la clé Kafka est `trip_id` pour conserver l’ordre des observations d’une même course dans sa partition.
- **Registre local de publication** (`RealJsonlProducer` + `scripts/publication_state.py`) : producteur configuré avec `acks=all` et `enable.idempotence=true`, écriture d’un reçu JSON d’offsets, et machine à états (`pending` / `publishing` / `published` / `uncertain`) protégée par verrou `fcntl`, écriture atomique et empreinte SHA-256. Un lot `published` n’est jamais republié ; un lot `publishing`/`uncertain` bloque tout renvoi aveugle et expose un diagnostic complet.

### Traitement Lakehouse, qualité & résilience (PySpark + Delta + PostgreSQL)
- **Contrôles qualité bloquants avant Gold** (`inspect_silver.py`) : unicité de `event_id`, champs obligatoires, cohérence `delay_minutes == delay_seconds / 60.0` et complétude d’enrichissement (`route_id`, `stop_id`, `line_name`, `stop_name`).
- **Cohérence inter-tables Gold** (`gold_cycle.py`) : les contrôles et les deux agrégats lisent la même version Delta Silver (`versionAsOf`) et vérifient que la somme des `event_count` de chaque table Gold égale le nombre exact d’observations Silver.
- **Retries sûrs & reprise sur panne** (`publish_postgres.py`) : retries bornés avec backoff exponentiel (`3` tentatives, `1 s` puis `2 s`) uniquement sur les erreurs transitoires PostgreSQL (`OperationalError`, `InterfaceError`) ; aucun retry sur les erreurs de qualité, de schéma ou les publications Kafka incertaines.
- **Observabilité locale** : mesure de fraîcheur de bout en bout (`scripts/measure_real_freshness.py`) et diagnostic de progression sans démarrer Spark (`scripts/inspect_real_progress.py`) avec seuils configurables (`unknown`, `no_new_snapshot`, `running`, `waiting`, `overdue`, `stale`, `inactive`).
- **Sécurité & isolation** : ports Docker confinés à `127.0.0.1`, séparation stricte simulation / test actif / réel (`postgres_target.py`), rôle PostgreSQL en lecture seule dédié à Tableau (`infra/postgres/004_tableau_readonly_role.sql`), audit sans secrets dans Git ni dans le classeur `.twb`.

---

## 5. Dashboards Tableau

Le classeur [BI/tableau/sncf_real_dashboard.twb](BI/tableau/sncf_real_dashboard.twb) consomme deux sources distinctes dans `sncf_real` (`gold_delay_by_line_15min` et `gold_station_delay_daily`) avec moyennes pondérées par `event_count`.

### Synthèse des retards
Trois KPI (observations analysées, retard moyen pondéré, retard maximal) et classements par ligne et par arrêt.

![Synthèse Tableau des retards SNCF](docs/screenshots/tableau-real-overview.png)

### Analyse détaillée des arrêts
Volume d’observations, retard moyen pondéré, part des observations > 5 minutes, retard maximal et filtre de période.

![Analyse détaillée des arrêts dans Tableau](docs/screenshots/tableau-real-station-analysis.png)

> Sur le périmètre réel actualisé (**2 110 observations**), Tableau affiche un retard moyen pondéré de **24,44 min** et un retard maximal de **390 min** (64 agrégats ligne / 346 agrégats arrêt). Les filtres se manipulent dans Tableau Desktop ; l’actualisation de l’affichage reste manuelle (**Données → Actualiser toutes les sources de données**).

---

## 6. Résultats validés & métriques

### Données réelles traitées
- **Premier instantané SNCF analysé** : `17 869` mises à jour d’arrêt brutes → `16 978` événements canoniques uniques exportés (`838` exclus avec courses `ADDED`/`CANCELED`, `53` arrêts `SKIPPED`).
- **Périmètre réel consolidé (Silver, PostgreSQL `sncf_real` et Tableau)** : **2 110 observations** uniques, **0** rejet, **64** agrégats ligne/15 min et **346** agrégats arrêt/jour.
- **Reprise sans doublon** : relance vérifiée sur checkpoints existants sans nouvel envoi Kafka, conservant exactement les `2 110` observations (`64` / `346` agrégats).

### Fraîcheur mesurée (session réelle active de 10 lots / 1 000 identifiants)
Mesurée sur la session `active-real-processing-_4isn3ze` (`exit_code: 0`, `--collection-interval 120 --interval 30 --gold-interval 60`, `100` observations/lot, `100 %` des identifiants confirmés) :

| Indicateur | Min | Médiane | Moyenne | Max |
|---|---:|---:|---:|---:|
| Fraîcheur `source → PostgreSQL` | 113,30 s | 152,44 s | 150,75 s | 193,49 s |
| Délai `collecteur → PostgreSQL` | 60,58 s | 94,64 s | 94,69 s | 134,20 s |
| Durée d’un cycle Gold/PostgreSQL *(16 publications)* | 4,61 s | 7,03 s | 7,49 s | 12,41 s |

> Objectif local indicatif (non-SLA) dans cette configuration : `collecteur → PostgreSQL` ≤ **150 s** et `source → PostgreSQL` ≤ **240 s**.

### Tests automatisés & CI
- **Java (JUnit 5)** : **94** tests réussis (`mvn -f producer-java/pom.xml test`).
- **Python / PySpark (`pytest`)** : **313** tests réussis (transformations, quality gates, cycles Gold, retries PostgreSQL, supervision, registre Kafka, fraîcheur, diagnostic et sécurité).
- **CI** : workflow GitHub Actions dans [.github/workflows/ci.yml](.github/workflows/ci.yml).

---

## 7. Démarrage rapide

### Prérequis
Docker Desktop, JDK 17, Maven, Python 3.12, et Tableau Desktop (avec pilote PostgreSQL) pour la BI.

### 1. Infrastructure & compte lecture seule Tableau

```bash
# Démarrer Kafka et PostgreSQL (ports confinés à 127.0.0.1)
docker compose up -d kafka postgres

# Initialiser les topics et schémas SQL (première installation uniquement)
bash scripts/create_topics.sh
bash scripts/create_real_topic.sh
# Voir docs/runbook.md pour 001_gold_tables.sql et 002_real_gold_tables.sql

# Initialiser le rôle lecture seule pour Tableau (après ajout de POSTGRES_TABLEAU_PASSWORD dans .env)
bash scripts/init_tableau_readonly_role.sh
```

### 2. Exécuter le pipeline réel

**Mode à la demande** (traite les données déjà présentes dans Kafka puis s’arrête) :

```bash
STREAMING_MODE=available_now bash scripts/run_real_pipeline.sh \
  <chemin_references_reelles>
```

**Mode streaming actif supervisé** (collecte SNCF → Java → Kafka → Bronze → Silver → Gold/PostgreSQL) :

```bash
.venv/bin/python scripts/run_active_real_pipeline.py \
  <chemin_references_reelles> \
  --execute \
  --interval 30 \
  --gold-interval 60 \
  --ingestion-template <dossier_collection_modele> \
  --collection-interval 120 \
  --collection-cycles 3 \
  --publication-limit 100
```

- Passer une valeur élevée à `--collection-cycles` (ex. `1000`) pour laisser la collecte tourner sur une longue session jusqu’à `Ctrl+C`.
- `Ctrl+C` arrête proprement tous les processus dans l’ordre inverse (`ingestion`, `gold`, `silver`, `bronze`).
- Pour inspecter la progression sans démarrer Spark : `.venv/bin/python scripts/inspect_real_progress.py <dossier_session>`.
- Pour arrêter Docker en conservant toutes les données : `docker compose stop` (ne pas utiliser `docker compose down -v`).

### 3. Lancer les tests

```bash
# Tests Java (94 tests)
mvn -f producer-java/pom.xml test

# Tests Python / PySpark (313 tests)
PYSPARK_PYTHON="$PWD/.venv/bin/python" SPARK_LOCAL_IP=127.0.0.1 TZ=UTC \
  PYTHONPATH="$PWD/spark/src:$PWD/scripts" .venv/bin/python -m pytest spark/tests -v
```

---

## 8. Structure du dépôt & Documentation

```text
├── producer-java/          # Collecteur HTTP GTFS-RT, décodeur Protobuf, mapper et producteur Kafka (Java 17)
├── spark/
│   ├── src/jobs/           # Jobs Bronze, Silver, Quality Gates, Gold, Publication Postgres, Fraîcheur
│   ├── src/transforms/     # Transformations pures Silver et agrégations Gold
│   └── tests/              # Suite pytest (313 tests)
├── scripts/                # Superviseurs actifs, registre de publication, diagnostic, scripts d'init
├── infra/postgres/         # Schémas SQL (public, sncf_real, sncf_active_test, rôle RO Tableau)
├── BI/tableau/             # Classeur Tableau Desktop et guide de connexion
├── docs/                   # Runbook, contrat de données, validation source réelle, captures
└── docker-compose.yml      # Kafka 4.1.0 (KRaft), Kafka UI (optionnel), PostgreSQL 17
```

- [Runbook d’exploitation](docs/runbook.md) : installation complète, commandes, reprise, diagnostic des pannes et sécurité.
- [Contrat de données](docs/data-contract.md) : schéma canonique, règles de mapping GTFS-RT et contrôles qualité.
- [Guide Tableau Desktop](BI/tableau/README.md) : connexion lecture seule (`sncf_tableau_ro`), calculs pondérés et réouverture sans secrets.
- [Validation initiale de la source réelle](docs/real-source.md) : analyse détaillée du premier instantané SNCF.

---

## 9. Limites assumées & pistes V2

- **Pas d’exactly-once universel** : l’idempotence Kafka couvre une session producteur ; la déduplication Silver est bornée au watermark d’1 jour ; Delta Lake et PostgreSQL ne forment pas une transaction atomique globale (les lignes disparues de Gold ne sont pas supprimées de PostgreSQL).
- **Contrainte matérielle locale (Mac 8 Go RAM)** : la consommation mémoire et le swap n’ont pas été mesurés pendant la session de 10 lots ; aucun benchmark de charge soutenue 24 h/24 n’est revendiqué.
- **Actualisation BI manuelle** : Tableau Desktop requiert un clic sur *Actualiser* ; un rafraîchissement automatique passerait par Tableau Server/Cloud ou Grafana.
- **Évolutions prévues en V2** : orchestration **Apache Airflow** (rafraîchissement périodique du GTFS statique et recalculs batch), alertes de service & **DLQ Kafka**, déploiement cloud (stockage objet ADLS/S3 + Kafka managé + Spark managé).
