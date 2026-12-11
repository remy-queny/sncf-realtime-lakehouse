-- Crée ou met à jour un rôle PostgreSQL en lecture seule pour Tableau Desktop
-- sur le schéma sncf_real uniquement.
--
-- Exécution attendue via scripts/init_tableau_readonly_role.sh ou psql :
--   psql -X -v ON_ERROR_STOP=1 \
--     -v tableau_user="$POSTGRES_TABLEAU_USER" \
--     -v tableau_password="$POSTGRES_TABLEAU_PASSWORD" \
--     -v target_db="$POSTGRES_DB" \
--     -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
--     < infra/postgres/004_tableau_readonly_role.sql

\set ON_ERROR_STOP on

SELECT set_config('app.tableau_user', :'tableau_user', false);
SELECT set_config('app.tableau_password', :'tableau_password', false);
SELECT set_config('app.target_db', :'target_db', false);

BEGIN;

DO $$
DECLARE
    v_user text := current_setting('app.tableau_user');
    v_password text := current_setting('app.tableau_password');
    v_db text := current_setting('app.target_db');
BEGIN
    IF v_user IS NULL OR btrim(v_user) = '' THEN
        RAISE EXCEPTION 'tableau_user est requis.';
    END IF;
    IF v_password IS NULL OR btrim(v_password) = '' THEN
        RAISE EXCEPTION 'tableau_password est requis.';
    END IF;
    IF v_db IS NULL OR btrim(v_db) = '' THEN
        RAISE EXCEPTION 'target_db est requis.';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_user) THEN
        EXECUTE format(
            'CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L',
            v_user,
            v_password
        );
    ELSE
        EXECUTE format(
            'ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L',
            v_user,
            v_password
        );
    END IF;

    EXECUTE format('REVOKE ALL ON DATABASE %I FROM %I', v_db, v_user);
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', v_db, v_user);

    EXECUTE format('REVOKE ALL ON SCHEMA public FROM %I', v_user);
    EXECUTE format('REVOKE ALL ON SCHEMA sncf_real FROM %I', v_user);
    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA sncf_real FROM %I', v_user);

    EXECUTE format('GRANT USAGE ON SCHEMA sncf_real TO %I', v_user);
    EXECUTE format(
        'GRANT SELECT ON TABLE sncf_real.gold_delay_by_line_15min, sncf_real.gold_station_delay_daily TO %I',
        v_user
    );
    EXECUTE format(
        'ALTER DEFAULT PRIVILEGES IN SCHEMA sncf_real GRANT SELECT ON TABLES TO %I',
        v_user
    );
END
$$;

COMMIT;
