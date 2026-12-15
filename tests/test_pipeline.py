import sys
from pathlib import Path

import pytest

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src"),
)

from database import get_engine

from pipeline_config import (
    ADVISORY_LOCK_ID,
    get_execution_plan,
)

from pipeline import (
    pipeline_lock,
    PipelineBusyError,
)

from pipeline_monitor import PipelineMonitor

from quality_checks import (
    run_quality_checks,
    summarize_results,
)


@pytest.fixture(scope="module")
def engine():
    value = get_engine()
    yield value
    value.dispose()


def scalar(engine, query, params=()):
    with engine.connect() as connection:
        return connection.exec_driver_sql(
            query,
            params,
        ).scalar_one()


def test_full_execution_plan():
    assert get_execution_plan("full") == [
        "extract",
        "transform",
        "load",
        "validate",
    ]


def test_incremental_execution_plan():
    assert get_execution_plan("incremental") == [
        "incremental",
        "validate",
    ]


def test_validation_execution_plan():
    assert get_execution_plan("validate") == [
        "validate"
    ]


def test_invalid_execution_mode():
    with pytest.raises(ValueError):
        get_execution_plan("invalid")


def test_advisory_lock_configuration():
    assert isinstance(ADVISORY_LOCK_ID, int)


def test_lock_acquisition(engine):
    with pipeline_lock(engine):
        assert True


def test_concurrent_execution_prevention(engine):
    with pipeline_lock(engine):
        with pytest.raises(PipelineBusyError):
            with pipeline_lock(engine):
                pass


def test_lock_release(engine):
    with pipeline_lock(engine):
        pass

    with pipeline_lock(engine):
        pass


def test_lock_release_after_exception(engine):
    with pytest.raises(RuntimeError):
        with pipeline_lock(engine):
            raise RuntimeError("Test failure")

    with pipeline_lock(engine):
        pass


@pytest.mark.parametrize(
    "table",
    [
        "orchestration_runs",
        "task_runs",
        "orchestration_quality",
    ],
)
def test_audit_tables(engine, table):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'audit'
          AND table_name = %s
        """,
        (table,),
    ) == 1


def test_quality_summary():
    results = [
        {"status": "PASSED"},
        {"status": "PASSED"},
        {"status": "FAILED"},
    ]

    assert summarize_results(results) == {
        "total": 3,
        "passed": 2,
        "failed": 1,
    }


def test_advanced_quality_checks():
    results = run_quality_checks()
    assert len(results) == 33


def test_all_quality_checks_pass():
    summary = summarize_results(
        run_quality_checks()
    )
    assert summary["failed"] == 0


def test_successful_full_run(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.orchestration_runs
        WHERE execution_mode = 'full'
          AND status = 'SUCCESS'
        """,
    ) >= 1


def test_successful_incremental_run(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.orchestration_runs
        WHERE execution_mode = 'incremental'
          AND status = 'SUCCESS'
        """,
    ) >= 1


def test_successful_validation_run(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.orchestration_runs
        WHERE execution_mode = 'validate'
          AND status = 'SUCCESS'
        """,
    ) >= 1


def test_failed_run_recorded(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.orchestration_runs
        WHERE status = 'FAILED'
        """,
    ) >= 1


def test_failed_task_recorded(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.task_runs
        WHERE status = 'FAILED'
        """,
    ) >= 1


def test_dependent_tasks_skipped(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.task_runs
        WHERE status = 'SKIPPED'
        """,
    ) >= 1


def test_successful_runs_have_successful_tasks(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.task_runs t
        JOIN audit.orchestration_runs r
          ON t.orchestration_id = r.orchestration_id
        WHERE r.status = 'SUCCESS'
          AND t.status <> 'SUCCESS'
        """,
    ) == 0


def test_completed_run_timestamps(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.orchestration_runs
        WHERE status <> 'RUNNING'
          AND finished_at IS NULL
        """,
    ) == 0


def test_task_durations(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.task_runs
        WHERE duration_seconds < 0
        """,
    ) == 0


def test_quality_results_persisted(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.orchestration_quality
        WHERE status = 'PASSED'
        """,
    ) >= 33


def test_full_run_task_count(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.task_runs
        WHERE orchestration_id = (
            SELECT MAX(orchestration_id)
            FROM audit.orchestration_runs
            WHERE execution_mode = 'full'
              AND status = 'SUCCESS'
        )
        """,
    ) == 4


def test_stale_run_recovery(engine):
    monitor = PipelineMonitor(engine)

    with pipeline_lock(engine):
        run_id = monitor.start_run("recovery_test")

        task_id = monitor.start_task(
            run_id,
            "test_task",
            1,
        )

        with engine.begin() as connection:
            connection.exec_driver_sql(
                """
                UPDATE audit.orchestration_runs
                SET started_at =
                    clock_timestamp() - INTERVAL '2 hours'
                WHERE orchestration_id = %s
                """,
                (run_id,),
            )

        recovered = monitor.recover_stale_runs()

        assert run_id in recovered

        assert scalar(
            engine,
            """
            SELECT status
            FROM audit.orchestration_runs
            WHERE orchestration_id = %s
            """,
            (run_id,),
        ) == "ABANDONED"

        assert scalar(
            engine,
            """
            SELECT status
            FROM audit.task_runs
            WHERE task_run_id = %s
            """,
            (task_id,),
        ) == "ABANDONED"


def test_original_warehouse_preserved(engine):
    assert scalar(
        engine,
        "SELECT COUNT(*) FROM warehouse.fact_orders",
    ) == 99441


def test_reliability_events_preserved(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM incremental.reliability_events
        """,
    ) >= 10


def test_no_running_orchestration_tasks(engine):
    assert scalar(
        engine,
        """
        SELECT COUNT(*)
        FROM audit.task_runs
        WHERE status = 'RUNNING'
        """,
    ) == 0
