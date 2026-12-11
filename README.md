# SNCF Real-Time Lakehouse

Projet local de data engineering pour normaliser des observations SNCF GTFS-RT, les traiter dans un lakehouse Delta et restituer des indicateurs de retard dans Tableau.

> État : jalons 1, 2, 3 et 4 clôturés côté code, tests et procédures ; durcissement sécurité du jalon 5 appliqué (ports Docker confinés à `127.0.0.1`, Metabase retiré sans toucher aux volumes métier, script SQL lecture seule Tableau `sncf_tableau_ro`, **94 tests Java** et **313 tests Python/Spark** réussis, reprise réelle vérifiée sur **2 110 observations** / `64` agrégats ligne / `346` agrégats arrêt). Actions manuelles restantes pour clôturer les jalons 5–6 : définir `POSTGRES_TABLEAU_PASSWORD` dans `.env` et initialiser le rôle lecture seule, actualiser Tableau Desktop sur le périmètre de 2 110 observations, confirmer les captures et enregistrer la courte démonstration. Airflow, les alertes de service, la DLQ Kafka et le cloud sont explicitement actés en V2.

## Architecture

```text
Java → Kafka → PySpark → Delta Lake Bronze / Silver / Gold → PostgreSQL → Tableau
```

- Bronze : payload JSON original et métadonnées Kafka.
- Silver : validation, déduplication, enrichissement GTFS et traçabilité des rejets.
- Gold : agrégats par ligne/fenêtre de 15 minutes et par arrêt/jour.
- PostgreSQL : publication des agrégats pour la BI ; Tableau utilise deux sources distinctes.

Deux modes coexistent : à la demande, Bronze/Silver utilisent `availableNow=True` et traitent les données disponibles avant de s’arrêter ; en mode actif, ils restent en micro-batches et un cycle périodique actualise Gold/PostgreSQL à partir d’une version Silver figée. Le parcours réel actif intègre également la collecte, la normalisation et la publication Kafka automatiques. Il a été validé sur une session locale de trois cycles ; cela ne constitue pas une validation de fonctionnement permanent ni une mesure de latence de bout en bout. L’actualisation de l’affichage Tableau reste manuelle.

Stack : Java 17, Kafka 4.1.0, PySpark 3.5.3, Delta Lake 3.2.0, PostgreSQL 17, Tableau Desktop, Docker Compose, JUnit, pytest et GitHub Actions. Exécution locale sur Mac, sans dépendance cloud.

## Dashboards Tableau

### Synthèse des retards

Trois KPI et deux graphiques : observations analysées, retard moyen pondéré, retard maximal, classements par ligne et par arrêt.

![Synthèse Tableau des retards SNCF](docs/screenshots/tableau-real-overview.png)

### Analyse des arrêts

Volume, retard moyen pondéré, part des observations au-delà de cinq minutes, maximum et filtre de période.

![Analyse détaillée des arrêts dans Tableau](docs/screenshots/tableau-real-station-analysis.png)

Les captures concernent le parcours réel historique, pas le test actif de simulation. Vérifier qu’elles correspondent à la démonstration à 110 observations. Les filtres se manipulent dans Tableau Desktop ; une connexion directe à PostgreSQL n’implique pas une actualisation automatique de l’affichage.

## Résultats validés

### Historique réel — 110 observations validées jusqu’à Tableau

| Date d’observation | Observations | Observations > 5 min | Part > 5 min |
|---|---:|---:|---:|
| 8 octobre 2026 | 10 | 0 | 0 % |
| 15 octobre 2026 | 100 | 39 | 39 % |
| Total historique | 110 | 39 | 35,45 % |

- État historique PostgreSQL avant le lot du 28 octobre : 7 agrégats ligne/fenêtre et 84 agrégats arrêt/jour ; chaque table représentait les mêmes 110 observations.
- Tableau sur les deux lots : moyenne pondérée affichée de 7,68 minutes et maximum de 45 minutes.
- Reprise réelle du 20 octobre : contenu Silver/PostgreSQL identique avant et après une relance sans nouvel envoi Kafka ; 110 observations Silver et 0 rejet dans ce contrôle.
- Qualité du 27 octobre : 14 cas ciblés d’enrichissement réussis, puis suite Python et inspection réelle confirmées sans erreur.

Le premier instantané a produit 16 978 événements normalisés/exportés ; 10 de ce lot, puis 100 d’un second lot, composent le périmètre historique validé jusqu’à Tableau. Le lot supplémentaire du 28 octobre porte désormais le total validé jusqu’à PostgreSQL à 210 observations. Les indicateurs métier du tableau ci-dessus concernent uniquement les 110 observations historiques ; aucun taux de retard, moyenne ou maximum actualisé sur 210 observations n’est déduit de cette extension. L’échantillon ne représente pas la ponctualité globale du réseau. Les compteurs portent sur des observations, pas sur des trains uniques ; le seuil est strictement supérieur à cinq minutes.

### Publication et traitement réels — 28 octobre 2026

Cette validation couvre la publication Kafka contrôlée, la non-republication du lot terminé, puis son traitement à la demande jusqu’à PostgreSQL. Elle ne démontre pas encore une session réelle automatique sur plusieurs instantanés.

| Contrôle | Résultat observé |
|---|---|
| Périmètre sélectionné | 400 observations réparties en 4 lots de 100 |
| Registre après le premier envoi | 1 lot `published`, 3 lots `pending`, aucun `publishing` ni `uncertain` |
| Lot effectivement publié | 100 observations vers `sncf.trip_updates.real.raw` |
| Reçu de publication | 100 accusés de réception, partition `0`, offsets `110` à `209` |
| Offset de fin après publication | `210` |
| Relance du même lot déjà publié | `published_now: false`, statut conservé à `published` |
| Contrôle broker avant/après cette relance | Offset de fin inchangé à `210`, comparaison des captures sans différence |

Le test valide l’absence de republication du lot déjà terminé dans ce scénario. Il ne démontre ni une garantie générale d’exactly-once ni la récupération après une publication partielle ou un résultat incertain. Les 300 observations des trois autres lots restent en attente ; elles ne sont pas incluses dans les 210 observations analytiques et leur publication n’est pas nécessaire pour clôturer le jalon 1.

Le référentiel du lot a été identifié dans `data/reference/real/periodic-21SubU`. L’empreinte SHA-256 de son manifeste correspondait à celle conservée dans les métadonnées de publication : `370b8d4b694814eebba3ba07262c1be8f2eec65b7cced8733d333b50e57e8741`.

Le traitement a été exécuté avec `scripts/run_real_pipeline.sh`, en mode `available_now`, avec les checkpoints réels existants, sans nouvel envoi Kafka. Les captures analytiques avant/après ont donné :

| Élément capturé | Avant | Après |
|---|---:|---:|
| Silver `trip_delays` | 110 observations | 210 observations |
| Silver `rejected_events` | 0 rejet | 0 rejet |
| `sncf_real.gold_delay_by_line_15min` | 7 agrégats | 13 agrégats |
| `sncf_real.gold_station_delay_daily` | 84 agrégats | 162 agrégats |

Le contrôle final a confirmé :

- Les 110 observations historiques sont conservées, avec un contenu inchangé.
- Les nouveaux identifiants correspondent exactement aux 100 observations attendues du JSONL source, dont l’empreinte a été vérifiée.
- Silver contient 210 observations uniques et aucun rejet.
- Les 13 agrégats ligne/fenêtre représentent 210 observations.
- Les 162 agrégats arrêt/jour représentent les mêmes 210 observations ; ne pas additionner les volumes des deux tables.

Le jalon 1 est terminé. La validation jusqu’à PostgreSQL porte sur 210 observations ; la validation Tableau reste sur 110 tant que l’actualisation et les contrôles du nouveau périmètre n’ont pas été effectués.

Preuves locales de cette session, sous `data/source_checks/active-real-ldCSXV/` : registre et reçus dans `publication/`, contrôles d’offset dans `publication/check-csPBuD/`, captures analytiques `before.json` et `after.json` dans `serving-check-FP8X7F/`, ainsi que le journal du traitement. Ces dossiers ne sont pas fournis par Git et ne constituent pas une procédure d’initialisation depuis un clone.

### Simulation — mode actif supervisé

- Bronze/Silver actifs et propagation d’un nouvel événement jusqu’à PostgreSQL sans recalcul manuel : passage de 3 à 4 observations.
- État final du test : 4 agrégats et 4 observations dans chacune des deux tables de `sncf_active_test` ; ne pas additionner leurs volumes.
- Reprise Bronze/Silver avec les mêmes checkpoints : aucune nouvelle ligne écrite sans nouvel envoi, puis traitement d’un événement supplémentaire.
- Inspection Silver intermédiaire : 3 observations, 0 rejet et quatre contrôles qualité réussis ; contrôles également réussis dans les cycles Gold suivants.
- Republication à Gold inchangé : contenu complet des deux tables PostgreSQL identique avant/après.
- Supervision commune : démarrage des trois jobs, arrêt par un seul `Ctrl+C`, sortie inattendue de Silver testée sous supervision Bronze/Silver, puis sortie inattendue de Gold testée sous supervision des trois jobs.
- Arrêt normal du superviseur en code `0` ; perte d’un job signalée en code `1`, même si ce job termine lui-même en code `0`.

Ces essais portent sur un très petit volume simulé, pas sur une collecte SNCF continue. Les durées affichées par les cycles excluent le démarrage de Spark et ne mesurent pas la latence Kafka/source → PostgreSQL.

Historique des résultats de tests documentés : 118 tests Python réussis sur une suite complète, puis 25 tests ciblés après ajout des six tests de supervision commune. Ces compteurs ne constituent pas un nouveau relevé global au 28 octobre. Les contrôles Kafka et la comparaison analytique avant/après ci-dessus sont des validations d’intégration distinctes et ne permettent pas de déduire un nouveau total de tests. La suite complète finale et la CI du commit retenu restent à confirmer.

## Utilisation

Prérequis : Docker Desktop, JDK 17, Maven, Python 3.12 ; Tableau Desktop et son pilote PostgreSQL pour la BI réelle.

Pour une installation complète, suivre le [runbook](docs/runbook.md). Sur une installation déjà préparée, démarrer les services nécessaires :

```bash
docker compose up -d kafka postgres
```

Kafka UI reste optionnel. Tous les ports Docker Compose (`9092`, `8080`, `5432`) sont confinés à `127.0.0.1`. Metabase a été retiré de `docker-compose.yml` (volumes métier `kafka_data` et `postgres_data` conservés).

Pour initialiser le compte PostgreSQL en lecture seule utilisé par Tableau Desktop (`sncf_tableau_ro`, schéma `sncf_real` uniquement), renseigner `POSTGRES_TABLEAU_PASSWORD` dans `.env` puis exécuter :

```bash
bash scripts/init_tableau_readonly_role.sh
```

### Parcours réel à la demande

Avec topic, tables, environnement Python et références déjà prêts :

```bash
STREAMING_MODE=available_now bash scripts/run_real_pipeline.sh \
  data/reference/real/periodic-21SubU
```

Ce chemin est celui du référentiel utilisé pour le lot du 28 octobre. Le lot historique utilisait notamment `data/reference/real/collection-eYyLYD`. Ces dossiers locaux ne sont pas recréés par Git : utiliser les références compatibles avec le lot à traiter, sans reprendre un ancien chemin aveuglément. Le mode `available_now` est explicite pour conserver une exécution à la demande. Cette commande traite les données déjà disponibles dans Kafka ; elle ne collecte ni ne publie de nouveaux événements. Conserver les checkpoints existants et ne pas lancer un second traitement sur le même périmètre. Actualiser les deux sources dans Tableau après validation du traitement et de la publication PostgreSQL.

### Publication réelle et test de non-republication

Le lanceur `scripts/publish_real_publication.py` publie un lot explicitement sélectionné avec `--batch-id` et `--execute`. La publication Kafka est distincte du traitement Spark/Gold/PostgreSQL.

Exemple utilisé pour tester la relance du lot déjà `published` de cette session :

```bash
.venv/bin/python scripts/publish_real_publication.py \
  data/source_checks/active-real-ldCSXV \
  --batch-id 45b99e449061724d8ff028ba8451cfd670741eb65d20c2e4c40988a429b2f5d1 \
  --execute
```

Dans l’état validé de ce registre, la relance retourne `published_now: false`, `status: published` et `event_count: 100`. L’offset de fin Kafka est resté à `210` avant et après la relance. La présence d’un chemin de reçu ou de log dans la réponse ne signifie pas qu’un nouvel envoi a eu lieu.

Cet exemple documente un test de non-republication, pas une préparation ou une première publication depuis un clone. Ne pas recréer le registre pour forcer un envoi, supprimer les reçus ou appliquer cette relance aveuglément à un lot en échec, `publishing` ou `uncertain`. Les trois lots `pending` ne font pas partie de ce test.

### Simulation à la demande

`run_demo.sh` produit un événement et lance le traitement ; `run_pipeline.sh` traite sans nouvel envoi. Conserver la configuration du parcours choisi et ne pas les lancer en parallèle d’un traitement visant les mêmes données/checkpoints.

### Simulation active supervisée

Lanceur : `scripts/run_active_simulation.py`. Avec `--with-gold`, il lance Bronze, Silver et le cycle Gold/PostgreSQL ; sans cette option, il conserve le mode Bronze/Silver seuls.

Préconditions : dossier de test déjà préparé avec Bronze Delta et les checkpoints attendus, références de simulation disponibles, topic existant et tables de `sncf_active_test` initialisées. Le script SQL dédié est `infra/postgres/003_active_test_gold_tables.sql` ; sa création échoue volontairement si le schéma existe déjà. Ne pas le supprimer pour contourner cette erreur.

Exemple du dossier local utilisé lors des essais :

```bash
.venv/bin/python scripts/run_active_simulation.py \
  data/validation/active-stream-ORGPHE \
  --interval 10 \
  --with-gold \
  --gold-interval 30 \
  --stop-timeout 30
```

Ce dossier et ses checkpoints ne sont pas fournis par Git. Cette commande n’est pas une procédure d’initialisation depuis un clone vierge. Utiliser son propre périmètre de test préparé ; ne pas lancer les jobs manuellement en doublon.

- `--interval` : intervalle de déclenchement Bronze/Silver, sans garantie de latence.
- `--gold-interval` : pause après un cycle ou un contrôle de version, pas une fréquence stricte de publication.
- Le lanceur ne produit aucun événement Kafka ; la publication Java reste séparée.
- Les logs sont dans le nouveau dossier affiché au démarrage : `bronze.log`, `silver.log`, `gold.log`.
- `Ctrl+C` demande l’arrêt de Gold, puis Silver et Bronze ; une escalade après dépassement du délai est signalée en erreur.
- `scripts/run_active_gold.py <dossier> --once` permet un cycle unique ; ne pas le lancer simultanément avec le Gold supervisé sur les mêmes données.

### Isolation des parcours

| Périmètre | Simulation à la demande | Réel à la demande | Test actif de simulation |
|---|---|---|---|
| Topic | `sncf.trip_updates.raw` | `sncf.trip_updates.real.raw` | `sncf.trip_updates.raw` — partagé avec la simulation |
| Delta | `data/lakehouse` | `data/lakehouse_real` | `data/validation/active-stream-<id>/lakehouse` |
| Checkpoints | `data/checkpoints` | `data/checkpoints_real` | `data/validation/active-stream-<id>/checkpoints` |
| Schéma PostgreSQL | `public` | `sncf_real` | `sncf_active_test` |

Le topic de simulation est partagé : un événement envoyé pendant le test actif pourra aussi être lu ultérieurement par le parcours de simulation habituel. Les données réelles restent distinctes. Le publisher vérifie les couples lakehouse/schéma autorisés, y compris le périmètre de test explicite.

## Fiabilité et limites

- Les contrôles Silver bloquent avant Gold : doublons, champs requis retenus, conversion secondes/minutes et complétude de `route_id`, `stop_id`, `line_name`, `stop_name`. La complétude ne garantit pas l’exactitude sémantique des noms GTFS ; une anomalie d’enrichissement n’est pas automatiquement déplacée vers les rejets.
- Le cycle Gold contrôle et agrège une même version Silver avec `versionAsOf`, puis recalcule les cumuls de cet instantané. Les deux écritures Delta et PostgreSQL ne constituent pas une transaction globale ; les échecs partiels restent à tester.
- Pour le cycle Gold/PostgreSQL, la version Silver publiée est mémorisée uniquement pendant l’exécution : Silver inchangée est ignorée, mais le premier cycle est rejoué après redémarrage. Ce mécanisme est distinct du registre local de publication Kafka. Sur les erreurs transitoires PostgreSQL (`OperationalError`, `InterfaceError`), `publish_gold_dataframes` applique un retry borné avec backoff exponentiel (`3` tentatives, `1 s` puis `2 s`) sur l’upsert idempotent ; les erreurs non transitoires et les échecs de *quality gates* ne sont jamais retentés. En cas d’échec persistant après écriture Delta Gold, la version Silver n’est pas mémorisée comme publiée et la relance recalcule/republie proprement sur la même version `versionAsOf`.
- La supervision détecte les sorties de processus. Le diagnostic de progression (`scripts/inspect_real_progress.py`) couvre l’absence de signal (`unknown`), la source sans nouvel instantané (`no_new_snapshot`) et les dépassements de seuils configurables (`overdue`/`stale`) sans conclure automatiquement à un blocage. Un arrêt normal (`Ctrl+C`, code `0`) ne garantit pas le vidage complet des messages en transit.
- Pour la publication Kafka réelle, le reçu de 100 accusés, le refus de republier un lot déjà `published` et le blocage automatique des états `publishing`/`uncertain` (`UncertainPublication`) sont testés. `scripts/publish_real_publication.py <collection_root>` (sans `--execute`) expose `attempts`, `last_error`, `receipt_exists`, `partial_receipt_exists` et `log_exists` pour diagnostiquer un envoi interrompu ; un échec ne justifie jamais de remettre aveuglément un lot à `pending` ni d’effacer son registre.
- Les checkpoints et upserts couvrent les scénarios testés, sans garantie universelle d’exactly-once. La déduplication Silver est bornée par watermark (1 jour). Sur le topic de simulation (`sncf.trip_updates.raw`), des messages non consommés expirés au-delà de la rétention Kafka (7 jours par défaut) déclenchent volontairement l’erreur `failOnDataLoss`.
- Le publisher reste limité à 10 000 agrégats par table. Les lignes disparues de Gold ne sont pas automatiquement supprimées de PostgreSQL.
- Le coût du recalcul périodique en mode actif a été observé sur 10 lots réels de 100 observations (session du 8 novembre 2026) : les cycles Gold/PostgreSQL ont duré entre 4,61 s et 12,41 s (médiane 7,03 s), mais la mémoire et le swap n’ont pas été relevés sur le Mac (8 Go de RAM) pendant cet essai. Aucun benchmark de charge soutenue n’est revendiqué.
- Les dashboards Tableau réels n’ont pas été basculés sur le schéma de test. Metabase a été retiré de `docker-compose.yml`. Les alertes de service, la DLQ Kafka, Airflow et le déploiement cloud sont explicitement reportés en V2.
- Ne pas versionner `.env`, secrets, données Delta, checkpoints, logs, reçus de publication ou exports volumineux. Les données et preuves locales de `data/source_checks/` ne sont pas nécessaires au clone du code. Les dossiers locaux `active-stream-*`, `trigger-regression-*` et les verrous des lanceurs doivent être ignorés ; conserver les données nécessaires à la reprise sur le disque.

## Documentation

- [Contrat de données](docs/data-contract.md) : format, mapping réel et couverture des contrôles.
- [Runbook](docs/runbook.md) : installation, parcours à la demande, mode actif réel, fraîcheur, pannes et sécurité.
- [Guide Tableau](BI/tableau/README.md) : connexion lecture seule (`sncf_tableau_ro`), calculs pondérés, filtres et réouverture sans secrets.
- [Validation historique de la source réelle](docs/real-source.md) : premier instantané et résultats d’origine.

## Avancement

### Socle déjà validé

- [x] Infrastructure locale Kafka, Kafka UI et PostgreSQL avec Docker Compose.
- [x] Producteur Java et simulateur Python, avec cas invalides.
- [x] Décodage GTFS-RT, mapping canonique et export JSONL réel.
- [x] Composant HTTP Java et script de collecte/préparation à la demande.
- [x] Références GTFS réelles avec manifeste de provenance.
- [x] Isolation simulation/réel : topics, Delta, checkpoints et schémas PostgreSQL.
- [x] Bronze/Silver incrémentaux, validation, déduplication et rejets traçables.
- [x] Contrôles Silver bloquants, dont complétude de l’enrichissement et 14 cas ciblés testés.
- [x] Agrégats Gold et publication PostgreSQL par upsert avec garde-fou de périmètre.
- [x] Scripts de démonstration, simulation et traitement réel à la demande.
- [x] Validation des 110 observations réelles jusqu’à PostgreSQL et Tableau.
- [x] Deux dashboards Tableau, sources distinctes, moyennes pondérées et filtre testé.
- [x] Actualisation manuelle Tableau après nouvelle publication : passage de 10 à 110 observations.
- [x] Captures d’état paramétrables et reprise normale à la demande vérifiée en simulation et en réel.
- [x] Tests Java/Python et CI GitHub Actions existants ; résultats locaux distingués du statut CI.
- [x] Documentation du parcours à la demande révisée et simulation vérifiée depuis un clone isolé.
- [x] Configuration de déclenchement explicite, avec mode à la demande conservé par défaut.
- [x] Bronze/Silver actifs et reprise avec checkpoints testés sur un périmètre de simulation dédié.
- [x] Cycle Gold réutilisant une session Spark, contrôles et cumuls sur une version Silver figée.
- [x] Publication dans `sncf_active_test`, protections de chemins testées et republication à contenu identique.
- [x] Lanceur Gold périodique, version inchangée ignorée et arrêt coopératif corrigé/testé.
- [x] Supervision commune des trois jobs, logs séparés, verrous et scénarios d’arrêt vérifiés.
- [x] Propagation automatique d’une nouvelle observation simulée jusqu’à PostgreSQL : passage de 3 à 4.
- [x] Publication réelle d’un lot de 100 observations avec 100 accusés Kafka, offsets `110` à `209`.
- [x] Refus de republier le même lot déjà terminé : `published_now: false` et offset de fin inchangé à `210`.
- [x] Captures analytiques avant/après le lot du 28 octobre : passage de 110 à 210 observations Silver, 0 rejet et de 7/84 à 13/162 agrégats PostgreSQL.
- [x] Jalon 1 terminé : 110 observations historiques inchangées, exactement 100 nouveaux identifiants et 210 observations représentées dans chacune des deux tables PostgreSQL.

### Clôture V1 — six jalons bornés

Les composants du socle ci-dessus sont acquis : ils ne sont pas à reconstruire. Cette liste organise le reste à faire ; elle distingue les tâches d’intégration, les validations et les finitions. Une vérification peut confirmer un point déjà réalisé sans nécessiter de nouveau développement. Les sous-points ne sont pas de nouveaux jalons.

Jalon 1 terminé le 28 octobre 2026. Jalon 2 terminé le 29 octobre 2026. Jalons 3 et 4 clôturés (mesures consolidées, diagnostic couvert par tests, retries sûrs PostgreSQL, reprise et procédures documentées). Jalon 5 finalisé côté code, tests (`94` Java + `313` Python/Spark) et durcissement sécurité ; restent uniquement les vérifications manuelles locales (mot de passe `POSTGRES_TABLEAU_PASSWORD` dans `.env`, clone isolé éventuel) et les actions GUI Tableau/démonstration du jalon 6.

| Jalon | Statut |
|---|---|
| 1 — Nouveau lot réel jusqu’à PostgreSQL | Terminé et validé |
| 2 — Session réelle automatique | Terminé et validé le 29 octobre 2026 |
| 3 — Fraîcheur et progression | Terminé et consolidé |
| 4 — Reprise réelle active et pannes retenues | Terminé (tests, retries sûrs et procédures) |
| 5 — Version finale, reproductibilité et sécurité | Sécurisation et suites validées (activation locale du rôle RO et clone isolé à confirmer) |
| 6 — Tableau, documentation et démonstration | Documentation consolidée (actualisation Tableau Desktop, captures et démo vidéo manuelles) |

#### Jalon 1 — Valider le nouveau lot réel jusqu’à PostgreSQL — terminé

- [x] Publier 100 observations dans Kafka et vérifier les 100 accusés de réception.
- [x] Vérifier la non-republication du lot déjà terminé.
- [x] Capturer l’état analytique avant traitement : 110 observations, 0 rejet, 7/84 agrégats.
- [x] Identifier le référentiel GTFS du nouveau lot : `data/reference/real/periodic-21SubU`, manifeste conforme à l’empreinte enregistrée.
- [x] Exécuter le parcours réel en `available_now`, avec les checkpoints existants.
- [x] Contrôler les nouvelles observations Silver : présence, déduplication, enrichissement et rejets éventuels.
- [x] Vérifier la conservation des 110 observations historiques et la publication des agrégats dans PostgreSQL, puis comparer les captures avant/après.

Critère de fin atteint : 210 observations uniques dans Silver, 0 rejet, 110 observations historiques inchangées et exactement 100 nouveaux identifiants attendus. PostgreSQL contient 13/162 agrégats, chaque table représentant les mêmes 210 observations. Aucun nouvel envoi ni traitement n’est nécessaire pour clôturer ce jalon ; l’actualisation Tableau relève du jalon 6.

#### Jalon 2 — Raccorder et valider la session réelle automatique

Réutiliser le collecteur, la normalisation, le registre et les composants actifs existants ; ne pas reconstruire le mode simulé déjà validé.

- [x] Définir et valider une configuration de démonstration locale :
      pause de 120 secondes entre cycles et publication limitée à
      100 observations par instantané, sur une session de trois cycles.
- [x] Raccorder et valider collecte → normalisation → publication Kafka
      sans commande manuelle entre les instantanés.
- [x] Tester la gestion des instantanés inchangés et du registre,
      puis valider l’utilisation du registre dans la session réelle.
- [x] Adapter et valider la supervision Bronze/Silver et le cycle
      Gold/PostgreSQL réels, avec protections de chemins et de schémas.
- [x] Conserver le mode à la demande et tester les protections
      d’isolation entre simulation et réel.
- [x] Démontrer, après un lancement commun, le traitement automatique
      de trois instantanés récents jusqu’à PostgreSQL.

Jalon 2 terminé et validé le 29 octobre 2026. Une session commune a collecté trois instantanés distincts et ajouté automatiquement 300 observations jusqu’à PostgreSQL. Les 510 observations historiques sont conservées sans modification. État final : 810 observations Silver uniques, aucun rejet, 34 agrégats ligne/fenêtre et 232 agrégats arrêt/jour, chaque table PostgreSQL représentant les mêmes 810 observations. Arrêt du superviseur en code 0.

Critère de fin : après un seul lancement, plusieurs instantanés réels récents atteignent PostgreSQL sans déclenchement manuel de chaque étape. La présence de lots déjà préparés ou une exécution à la demande ne suffit pas à le démontrer. Un service permanent 24 h/24 et un rafraîchissement automatique de Tableau ne sont pas exigés. Les mesures détaillées de fraîcheur et les scénarios de panne restent dans les jalons 3 et 4.

#### Jalon 3 — Mesurer la fraîcheur et suivre la progression — terminé

Bilan consolidé de la session réelle de 10 lots du 8 novembre 2026 (`data/source_checks/active-real-processing-_4isn3ze/`, `exit_code: 0`, `--collection-interval 120 --interval 30 --gold-interval 60`, limite `100` observations/lot) :

| Indicateur (10 lots / 1 000 identifiants confirmés 100/100) | Min | Médiane | Moyenne | Max |
|---|---:|---:|---:|---:|
| Fraîcheur `source → PostgreSQL` (`source_published_at` → `postgres_published_at`) | 113,30 s | 152,44 s | 150,75 s | 193,49 s |
| Délai `collecteur → PostgreSQL` (`collected_at` → `postgres_published_at`) | 60,58 s | 94,64 s | 94,69 s | 134,20 s |
| Durée d’un cycle Gold/PostgreSQL (16 publications dans `gold.log`, hors démarrage Spark/pauses) | 4,61 s | 7,03 s | 7,49 s | 12,41 s |

- Progression observée dans `gold.log` : de `1 110` observations Silver (`v19`) à `2 110` observations Silver (`v39`), `0` doublon, `64` agrégats ligne/fenêtre et `346` agrégats arrêt/jour.
- Objectif local indicatif fondé sur les mesures (pas un SLA) : `collecteur → PostgreSQL` ≤ `150 s` et `source → PostgreSQL` ≤ `240 s` dans la configuration locale documentée.
- Seuils configurables du diagnostic (`scripts/inspect_real_progress.py`) : `--collection-timeout 300`, `--kafka-timeout 300`, `--gold-timeout 180` (détail des horodatages et statuts dans `docs/runbook.md`, section 10).
- Limite explicite conservée : la consommation mémoire et le swap n’ont pas été relevés pendant cette session ; aucun benchmark de charge soutenue n’est revendiqué.

- [x] Consolider les mesures en distinguant fraîcheur source → PostgreSQL et délai collecteur → PostgreSQL, sans les confondre avec la durée d’un cycle Gold.
- [x] Documenter les horodatages et les informations de progression disponibles : collecte, publication Kafka, traitement et publication analytique.
- [x] Compléter les tests du diagnostic : source sans nouvel instantané, absence de signal et dépassement des seuils ; distinguer ces situations sans conclure automatiquement à un blocage (`45` tests dédiés réussis).
- [x] Documenter les seuils configurables, les résultats et les limites ; définir un objectif local de fraîcheur fondé sur les mesures, pas une garantie de délai.
- [x] Relancer les tests concernés, vérifier les modifications et préparer les commits.
- [x] Observation mémoire/swap : non réalisée pendant cette session ; limite conservée explicitement dans le bilan, sans présenter ce contrôle comme validé.

#### Jalon 4 — Valider la reprise réelle active et les pannes retenues — terminé

- [x] Tester l’arrêt et le redémarrage réels avec les mêmes checkpoints et le même registre ; contrôler doublons et conservation de l’historique (reprise réelle vérifiée sans nouvel envoi : `2 110` observations / `64` agrégats ligne / `346` agrégats arrêt inchangés, `0` doublon).
- [x] Tester une interruption de publication Kafka et documenter le diagnostic des états `publishing`/`uncertain`, sans renvoi aveugle (`publish_real_publication.py` expose `attempts`, `last_error`, `receipt_exists`, `partial_receipt_exists`, `log_exists` ; procédure documentée en section 10 de `docs/runbook.md`).
- [x] Tester un échec partiel du cycle Gold/PostgreSQL et sa récupération (échec après écriture Delta Gold ou entre les deux tables Delta Gold, puis reprise idempotente sur la même version `versionAsOf`).
- [x] Ajouter et tester les retries/backoffs prévus uniquement sur les opérations dont la relance est sûre : retry exponentiel borné (`3` tentatives, `1 s` / `2 s`) sur `OperationalError` / `InterfaceError` dans `publish_postgres.py`, aucun retry sur erreurs non transitoires ni sur un envoi Kafka `uncertain`.
- [x] Documenter les limites de l’arrêt et du vidage des données en attente (`docs/runbook.md`, section 10).

#### Jalon 5 — Valider la version finale, la reproductibilité et la sécurité

- [x] Exécuter les suites complètes Java/Python (`94` tests JUnit 5 + `313` tests pytest/PySpark réussis) et corriger `PYTHONPATH` dans `.github/workflows/ci.yml` (statut CI distant à confirmer après push).
- [x] Confirmer l’absence de régression du parcours réel à la demande (`run_real_pipeline.sh` réussi, `64`/`346` agrégats conservés ; sur la simulation locale, `failOnDataLoss` signale correctement l’expiration par rétention Kafka de l’offset 3 datant d’octobre).
- [ ] Vérifier, depuis un clone isolé, l’installation et l’initialisation des parcours documentés sans dépendre des dossiers temporaires de développement.
- [x] Confiner les ports Docker Compose (`9092`, `8080`, `5432`) à `127.0.0.1` et le verrouiller par test (`test_security_config.py`).
- [x] Créer le script SQL idempotent et le lanceur du compte PostgreSQL en lecture seule pour Tableau (`infra/postgres/004_tableau_readonly_role.sql`, `scripts/init_tableau_readonly_role.sh`) — reste à exécuter en local après renseignement de `POSTGRES_TABLEAU_PASSWORD` dans `.env`.
- [x] Vérifier l’absence de secrets dans Git, les logs partagés et le classeur Tableau (`BI/tableau/sncf_real_dashboard.twb` vérifié sans `password=`).
- [x] Retirer Metabase et ses références inutiles (`docker-compose.yml`, `docs/metabase.md`, `scripts/run_demo.sh`, `docs/runbook.md`) sans supprimer les volumes métier (`kafka_data`, `postgres_data`).

#### Jalon 6 — Finaliser Tableau, la documentation et la démonstration

Les deux dashboards existent déjà : les vérifier et les présenter, sans les reconstruire.

- [ ] Après publication PostgreSQL, actualiser les deux sources Tableau (avec `sncf_tableau_ro`) et vérifier périodes, filtres et indicateurs sur le périmètre de `2 110` observations par comparaison avec PostgreSQL.
- [ ] Vérifier la sauvegarde et la réouverture du classeur sans secrets.
- [ ] Confirmer ou actualiser les captures propres des dashboards.
- [ ] Enregistrer une courte démonstration du parcours réel automatique, puis de l’actualisation manuelle Tableau.
- [x] Consolider README, runbook, guide Tableau (`BI/tableau/README.md`) et contrat de données : résultats, limites, commandes de démarrage, d’arrêt et de reprise.
- [x] Acter explicitement le périmètre de clôture : contrôles additionnels, alertes de service, DLQ Kafka, Airflow et cloud sont reportés en V2.

### Hors du chemin de clôture — V2 et évolutions

Ces éléments ne doivent pas allonger automatiquement les six jalons :

- [ ] Airflow en V2 pour planifier références GTFS, contrôles, recalculs et publications batch.
- [ ] Trajectoire Azure optionnelle, sans dépendance cloud pour terminer la V1 locale.
- [ ] Analyses temporelles, heatmaps, distributions et percentiles après validation d’un historique et d’une granularité adaptés.
- [ ] Topics `validated`, alertes de service et DLQ si retenus explicitement comme extensions.
- [ ] Haute disponibilité, fonctionnement permanent et tests de charge poussés : hors de la démonstration locale visée.
