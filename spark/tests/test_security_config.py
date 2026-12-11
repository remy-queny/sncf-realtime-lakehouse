import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_docker_compose_binds_all_ports_to_loopback_and_removes_metabase():
    content = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")

    assert "metabase" not in content.lower()
    assert "kafka_data:" in content
    assert "postgres_data:" in content

    port_mappings = re.findall(r'^\s*-\s*"([^"]+)"\s*$', content, flags=re.MULTILINE)
    assert port_mappings, "Au moins un mapping de port attendu dans docker-compose.yml"
    for mapping in port_mappings:
        assert mapping.startswith("127.0.0.1:"), (
            f"Port exposé hors interface locale : {mapping}"
        )


def test_tableau_readonly_sql_grants_only_select_on_sncf_real():
    sql = (
        ROOT / "infra/postgres/004_tableau_readonly_role.sql"
    ).read_text(encoding="utf-8")

    assert "GRANT USAGE ON SCHEMA sncf_real" in sql
    assert "GRANT SELECT ON TABLE sncf_real.gold_delay_by_line_15min" in sql
    assert "gold_station_delay_daily" in sql
    assert "NOSUPERUSER NOCREATEDB NOCREATEROLE" in sql
    assert "INSERT" not in sql.upper()
    assert "UPDATE" not in sql.upper()
    assert "DELETE" not in sql.upper()
    assert "change_me" not in sql


def test_tableau_workbook_contains_no_embedded_password():
    workbook = (
        ROOT / "BI/tableau/sncf_real_dashboard.twb"
    ).read_text(encoding="utf-8")

    assert not re.search(r"\bpassword\s*=", workbook, flags=re.IGNORECASE)
