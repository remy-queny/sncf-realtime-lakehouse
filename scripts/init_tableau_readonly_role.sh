#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

TABLEAU_USER="${POSTGRES_TABLEAU_USER:-sncf_tableau_ro}"
TABLEAU_PASSWORD="${POSTGRES_TABLEAU_PASSWORD:-}"

if [[ -z "$TABLEAU_PASSWORD" ]]; then
  echo "Erreur : définir POSTGRES_TABLEAU_PASSWORD (dans .env ou l'environnement) avant d'exécuter ce script." >&2
  exit 1
fi

if [[ "$TABLEAU_PASSWORD" == "change_me" || "$TABLEAU_PASSWORD" == "change_me_readonly" ]]; then
  echo "Erreur : remplacer le mot de passe d'exemple par un mot de passe local avant d'initialiser le rôle lecture seule." >&2
  exit 1
fi

COMPOSE=(docker compose)
if [[ -n "${COMPOSE_PROJECT_NAME:-}" ]]; then
  COMPOSE=(docker compose -p "$COMPOSE_PROJECT_NAME")
fi

"${COMPOSE[@]}" exec -T \
  -e TABLEAU_USER="$TABLEAU_USER" \
  -e TABLEAU_PASSWORD="$TABLEAU_PASSWORD" \
  postgres sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" psql -X -v ON_ERROR_STOP=1 \
    -v tableau_user="$TABLEAU_USER" \
    -v tableau_password="$TABLEAU_PASSWORD" \
    -v target_db="$POSTGRES_DB" \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < infra/postgres/004_tableau_readonly_role.sql

echo "Rôle PostgreSQL en lecture seule initialisé : $TABLEAU_USER (schéma sncf_real uniquement)."
