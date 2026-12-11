import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from inspect_real_progress import build_report, read_events


def test_reader_ignores_noise_and_incomplete_lines(tmp_path):
    path = tmp_path / "ingestion.log"
    path.write_text(
        'Message Java\n'
        '{"stage": "collection_started", "timestamp": "2026-11-08T17:00:00Z"}\n'
        '{"stage":\n',
        encoding="utf-8",
    )

    assert read_events(path) == [{
        "stage": "collection_started",
        "timestamp": "2026-11-08T17:00:00Z",
    }]


def test_missing_log_has_no_events(tmp_path):
    assert read_events(tmp_path / "missing.log") == []


def test_completed_ingestion_is_inactive_but_gold_remains_monitored():
    ingestion = [
        {
            "stage": "collection_completed",
            "timestamp": "2026-11-08T17:00:00Z",
            "new_snapshot_count": 0,
        },
        {"status": "session_completed"},
    ]
    gold = [{
        "stage": "gold_check_completed",
        "timestamp": "2026-11-08T17:59:30Z",
        "publication_performed": False,
    }]

    report = build_report(
        ingestion, gold, now="2026-11-08T18:00:00Z"
    )

    assert report["ingestion_completed"] is True
    assert report["last_collection_observation"] == "no_new_snapshot"
    assert report["stages"]["collection"]["status"] == "inactive"
    assert report["stages"]["kafka"]["status"] == "inactive"
    assert report["stages"]["gold"]["status"] == "waiting"
    assert report["session_state"] == "not_confirmed_stopped"


@pytest.mark.parametrize(
    "exit_code,expected_state",
    [(0, "stopped"), (1, "failed")],
)
def test_stopped_session_preserves_exit_status(exit_code, expected_state):
    report = build_report(
        [], [],
        now="2026-11-08T18:00:00Z",
        exit_code=exit_code,
    )

    assert report["session_state"] == expected_state
    assert all(
        stage["status"] == "inactive"
        for stage in report["stages"].values()
    )


def test_missing_signals_do_not_imply_healthy_processes():
    report = build_report(
        [], [], now="2026-11-08T18:00:00Z"
    )

    assert all(
        stage["status"] == "unknown"
        for stage in report["stages"].values()
    )
    assert report["last_collection_observation"] == "unknown"
    assert report["session_state"] == "not_confirmed_stopped"


def test_source_without_new_snapshot_is_distinguished_from_stall():
    ingestion = [
        {
            "stage": "collection_started",
            "timestamp": "2026-11-08T17:58:00Z",
        },
        {
            "stage": "collection_completed",
            "timestamp": "2026-11-08T17:58:02Z",
            "new_snapshot_count": 0,
        },
        {
            "stage": "kafka_publication_started",
            "timestamp": "2026-11-08T17:58:03Z",
        },
        {
            "stage": "kafka_publication_completed",
            "timestamp": "2026-11-08T17:58:04Z",
            "published_batches": 0,
            "published_events": 0,
        },
    ]
    gold = [
        {
            "stage": "gold_check_started",
            "timestamp": "2026-11-08T17:59:00Z",
        },
        {
            "stage": "gold_check_completed",
            "timestamp": "2026-11-08T17:59:01Z",
            "publication_performed": False,
        },
    ]

    report = build_report(
        ingestion, gold, now="2026-11-08T18:00:00Z"
    )

    assert report["last_collection_observation"] == "no_new_snapshot"
    assert report["stages"]["collection"]["status"] == "waiting"
    assert report["stages"]["kafka"]["status"] == "waiting"
    assert report["stages"]["gold"]["status"] == "waiting"
    assert report["session_state"] == "not_confirmed_stopped"


def test_latest_collection_observation_uses_most_recent_timestamp():
    ingestion = [
        {
            "stage": "collection_completed",
            "timestamp": "2026-11-08T17:55:00Z",
            "new_snapshot_count": 1,
        },
        {
            "stage": "collection_completed",
            "timestamp": "2026-11-08T17:59:00Z",
            "new_snapshot_count": 0,
        },
    ]

    report = build_report(
        ingestion, [], now="2026-11-08T18:00:00Z"
    )

    assert report["last_collection_observation"] == "no_new_snapshot"
    assert report["stages"]["collection"]["status"] == "waiting"
    assert report["stages"]["kafka"]["status"] == "unknown"
    assert report["stages"]["gold"]["status"] == "unknown"


def test_configurable_thresholds_distinguish_overdue_and_stale_without_marking_failed():
    ingestion = [
        {
            "stage": "collection_completed",
            "timestamp": "2026-11-08T17:54:00Z",
            "new_snapshot_count": 1,
        },
        {
            "stage": "kafka_publication_started",
            "timestamp": "2026-11-08T17:57:00Z",
        },
    ]
    gold = [
        {
            "stage": "gold_check_completed",
            "timestamp": "2026-11-08T17:58:00Z",
            "publication_performed": True,
        },
    ]

    report = build_report(
        ingestion,
        gold,
        now="2026-11-08T18:00:00Z",
        collection_timeout=300,
        kafka_timeout=120,
        gold_timeout=180,
    )

    assert report["last_collection_observation"] == "new_snapshot"
    assert report["stages"]["collection"]["status"] == "stale"
    assert report["stages"]["kafka"]["status"] == "overdue"
    assert report["stages"]["gold"]["status"] == "waiting"
    assert report["session_state"] == "not_confirmed_stopped"


def test_partial_signals_keep_silent_stages_unknown():
    ingestion = [
        {
            "stage": "collection_completed",
            "timestamp": "2026-11-08T17:59:30Z",
        },
    ]

    report = build_report(
        ingestion, [], now="2026-11-08T18:00:00Z"
    )

    assert report["last_collection_observation"] == "unknown"
    assert report["stages"]["collection"]["status"] == "waiting"
    assert report["stages"]["kafka"]["status"] == "unknown"
    assert report["stages"]["gold"]["status"] == "unknown"
