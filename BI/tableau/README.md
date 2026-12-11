# Guide Tableau Desktop — SNCF Real-Time Lakehouse

## 1. Connexion PostgreSQL (lecture seule)

Les dashboards réels (`BI/tableau/sncf_real_dashboard.twb`) s’appuient exclusivement sur le schéma `sncf_real` de PostgreSQL.

1. Initialiser le rôle lecture seule (une fois PostgreSQL et `002_real_gold_tables.sql` prêts) :

```bash
bash scripts/init_tableau_readonly_role.sh
```

2. Dans Tableau Desktop, connecter les deux sources distinctes avec le rôle lecture seule (`sncf_tableau_ro` par défaut) :
   - **Hôte** : `localhost` (`127.0.0.1`)
   - **Port** : `5432`
   - **Base** : valeur `POSTGRES_DB` (ex. `sncf_analytics`)
   - **Utilisateur** : `sncf_tableau_ro` (ne pas utiliser le compte propriétaire `POSTGRES_USER` en lecture/écriture)
   - **Mot de passe** : saisir localement au moment de l’ouverture ; **ne jamais enregistrer le mot de passe dans le classeur `.twb`**.

## 2. Sources distinctes et règle d’agrégation

Le classeur utilise **deux sources séparées** (sans jointure entre elles) :

- `sncf_real.gold_delay_by_line_15min` : agrégats par ligne et fenêtre de 15 minutes.
- `sncf_real.gold_station_delay_daily` : agrégats par arrêt et journée.

Chaque table représente l’ensemble des observations Silver publiées : **ne pas additionner leurs volumes**.

Pour tout retard moyen agrégé sur plusieurs fenêtres ou plusieurs jours, utiliser la **moyenne pondérée** par `event_count` :

```text
SUM([average_delay_minutes] * [event_count]) / SUM([event_count])
```

## 3. Actualisation et réouverture sans secrets

- Une connexion directe à PostgreSQL dans Tableau Desktop n’actualise pas l’affichage en temps réel automatiquement : cliquer sur **Données → Actualiser toutes les sources de données** après une publication PostgreSQL.
- Vérifier les totaux affichés (observations analysées, nombre de lignes/arrêts, retard maximal et part > 5 min) par comparaison avec PostgreSQL (`sncf_real`).
- Avant tout commit de `BI/tableau/sncf_real_dashboard.twb`, fermer puis rouvrir le classeur pour confirmer que Tableau redemande le mot de passe et vérifier l’absence d’attribut `password=` dans le XML.
