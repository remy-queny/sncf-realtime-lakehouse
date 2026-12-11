from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import pytest

from jobs import publish_postgres as publisher


def test_publication_rejects_target_before_spark_or_database_access():
    lines = Mock()
    stations = Mock()

    with patch.object(publisher.psycopg, "connect") as connect:
        with pytest.raises(ValueError):
            publisher.publish_gold_dataframes(
                lines=lines,
                stations=stations,
                lakehouse_root=publisher.PROJECT_ROOT / "data/lakehouse_real",
                target_schema="sncf_active_test",
            )

    lines.select.assert_not_called()
    connect.assert_not_called()


def test_publication_reuses_upserts_for_both_tables(monkeypatch):
    for name, value in (
        ("POSTGRES_DB", "test_db"),
        ("POSTGRES_USER", "test_user"),
        ("POSTGRES_PASSWORD", "test_password"),
    ):
        monkeypatch.setenv(name, value)

    line = SimpleNamespace(
        window_start_utc="2026-10-27 17:00:00",
        window_end_utc="2026-10-27 17:15:00",
        route_id="J", line_name="Ligne J simulation",
        event_count=3, delayed_trip_count=1,
        average_delay_minutes=4.0, max_delay_minutes=12.0,
    )
    station = SimpleNamespace(
        event_date=date(2026, 10, 27), stop_id="STOP-J",
        stop_name="Arrêt simulé J", delayed_event_count=1,
        average_delay_minutes=4.0, max_delay_minutes=12.0,
        event_count=3,
    )
    lines = Mock()
    stations = Mock()

    with (
        patch.object(publisher, "date_format") as date_format,
        patch.object(publisher, "collect_small_table", side_effect=[[line], [station]]) as collect,
        patch.object(publisher.psycopg, "connect") as connect,
    ):
        result = publisher.publish_gold_dataframes(
            lines=lines,
            stations=stations,
            lakehouse_root=publisher.PROJECT_ROOT / "data/validation/active-stream-unit/lakehouse",
            target_schema="sncf_active_test",
        )

    assert result == (1, 1)
    assert date_format.call_count == 2
    assert collect.call_count == 2
    cursor = connect.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
    calls = cursor.executemany.call_args_list
    assert len(calls) == 2
    assert calls[0].args[1] == [(
        datetime(2026, 10, 27, 17, 0),
        datetime(2026, 10, 27, 17, 15),
        "J", "Ligne J simulation", 3, 1, 4.0, 12.0,
    )]
    assert calls[1].args[1] == [(
        date(2026, 10, 27), "STOP-J", "Arrêt simulé J", 1, 4.0, 12.0, 3,
    )]
    line_query = calls[0].args[0].as_string()
    station_query = calls[1].args[0].as_string()
    assert '"sncf_active_test"."gold_delay_by_line_15min"' in line_query
    assert '"sncf_active_test"."gold_station_delay_daily"' in station_query
    assert "ON CONFLICT" in line_query
    assert "ON CONFLICT" in station_query


def _sample_rows():
    line = SimpleNamespace(
        window_start_utc="2026-10-27 17:00:00",
        window_end_utc="2026-10-27 17:15:00",
        route_id="J", line_name="Ligne J simulation",
        event_count=3, delayed_trip_count=1,
        average_delay_minutes=4.0, max_delay_minutes=12.0,
    )
    station = SimpleNamespace(
        event_date=date(2026, 10, 27), stop_id="STOP-J",
        stop_name="Arrêt simulé J", delayed_event_count=1,
        average_delay_minutes=4.0, max_delay_minutes=12.0,
        event_count=3,
    )
    return [line], [station]


def test_transient_postgres_error_retries_with_backoff_without_recollecting(monkeypatch):
    for name, value in (
        ("POSTGRES_DB", "test_db"),
        ("POSTGRES_USER", "test_user"),
        ("POSTGRES_PASSWORD", "test_password"),
    ):
        monkeypatch.setenv(name, value)

    line_rows, station_rows = _sample_rows()
    sleeps = []
    connection = MagicMock()
    cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value

    with (
        patch.object(publisher, "date_format"),
        patch.object(publisher, "collect_small_table", side_effect=[line_rows, station_rows]) as collect,
        patch.object(
            publisher.psycopg,
            "connect",
            side_effect=[
                publisher.psycopg.OperationalError("connection reset"),
                publisher.psycopg.OperationalError("still starting"),
                connection,
            ],
        ) as connect,
    ):
        result = publisher.publish_gold_dataframes(
            lines=Mock(),
            stations=Mock(),
            lakehouse_root=publisher.PROJECT_ROOT / "data/validation/active-stream-unit/lakehouse",
            target_schema="sncf_active_test",
            max_attempts=3,
            initial_backoff_seconds=1.5,
            sleeper=sleeps.append,
        )

    assert result == (1, 1)
    assert collect.call_count == 2
    assert connect.call_count == 3
    assert sleeps == [1.5, 3.0]
    assert cursor.executemany.call_count == 2


def test_transient_postgres_error_stops_after_max_attempts(monkeypatch):
    for name, value in (
        ("POSTGRES_DB", "test_db"),
        ("POSTGRES_USER", "test_user"),
        ("POSTGRES_PASSWORD", "test_password"),
    ):
        monkeypatch.setenv(name, value)

    line_rows, station_rows = _sample_rows()
    sleeps = []

    with (
        patch.object(publisher, "date_format"),
        patch.object(publisher, "collect_small_table", side_effect=[line_rows, station_rows]),
        patch.object(
            publisher.psycopg,
            "connect",
            side_effect=publisher.psycopg.OperationalError("postgres unavailable"),
        ) as connect,
    ):
        with pytest.raises(publisher.psycopg.OperationalError, match="postgres unavailable"):
            publisher.publish_gold_dataframes(
                lines=Mock(),
                stations=Mock(),
                lakehouse_root=publisher.PROJECT_ROOT / "data/validation/active-stream-unit/lakehouse",
                target_schema="sncf_active_test",
                max_attempts=3,
                initial_backoff_seconds=0.5,
                sleeper=sleeps.append,
            )

    assert connect.call_count == 3
    assert sleeps == [0.5, 1.0]


def test_non_transient_postgres_error_is_not_retried(monkeypatch):
    for name, value in (
        ("POSTGRES_DB", "test_db"),
        ("POSTGRES_USER", "test_user"),
        ("POSTGRES_PASSWORD", "test_password"),
    ):
        monkeypatch.setenv(name, value)

    line_rows, station_rows = _sample_rows()
    sleeps = []

    with (
        patch.object(publisher, "date_format"),
        patch.object(publisher, "collect_small_table", side_effect=[line_rows, station_rows]),
        patch.object(
            publisher.psycopg,
            "connect",
            side_effect=publisher.psycopg.ProgrammingError("schema missing"),
        ) as connect,
    ):
        with pytest.raises(publisher.psycopg.ProgrammingError, match="schema missing"):
            publisher.publish_gold_dataframes(
                lines=Mock(),
                stations=Mock(),
                lakehouse_root=publisher.PROJECT_ROOT / "data/validation/active-stream-unit/lakehouse",
                target_schema="sncf_active_test",
                max_attempts=3,
                initial_backoff_seconds=1.0,
                sleeper=sleeps.append,
            )

    assert connect.call_count == 1
    assert sleeps == []


@pytest.mark.parametrize("max_attempts", [0, -1, True])
def test_invalid_retry_attempts_are_rejected(max_attempts):
    with pytest.raises(ValueError, match="max_attempts"):
        publisher.publish_gold_dataframes(
            lines=Mock(),
            stations=Mock(),
            lakehouse_root=publisher.PROJECT_ROOT / "data/lakehouse",
            target_schema="public",
            max_attempts=max_attempts,
        )


@pytest.mark.parametrize("backoff", [-0.1, True, float("nan"), float("inf")])
def test_invalid_backoff_is_rejected(backoff):
    with pytest.raises(ValueError, match="initial_backoff_seconds"):
        publisher.publish_gold_dataframes(
            lines=Mock(),
            stations=Mock(),
            lakehouse_root=publisher.PROJECT_ROOT / "data/lakehouse",
            target_schema="public",
            initial_backoff_seconds=backoff,
        )
