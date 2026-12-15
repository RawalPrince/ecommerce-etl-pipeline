import argparse
import subprocess
import time

from contextlib import contextmanager

from database import get_engine
from load import setup_logging, logger

from pipeline_config import (
    BASE_DIR,
    SRC_DIR,
    TASKS,
    PYTHON_EXECUTABLE,
    ADVISORY_LOCK_ID,
    EXPECTED_DATABASE,
    get_execution_plan,
)

from pipeline_monitor import PipelineMonitor

from quality_checks import (
    run_quality_checks,
    summarize_results,
)


class PipelineBusyError(RuntimeError):
    pass


class PipelineTaskError(RuntimeError):
    pass


@contextmanager
def pipeline_lock(engine):
    connection = engine.raw_connection()
    acquired = False

    try:
        connection.driver_connection.autocommit = True

        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")

            if cursor.fetchone()[0] != EXPECTED_DATABASE:
                raise RuntimeError("Unexpected database")

            cursor.execute(
                "SELECT pg_try_advisory_lock(%s)",
                (ADVISORY_LOCK_ID,),
            )

            acquired = cursor.fetchone()[0]

        if not acquired:
            raise PipelineBusyError(
                "Another orchestrated pipeline is running"
            )

        logger.info("Pipeline advisory lock acquired")

        yield

    finally:
        try:
            if acquired:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT pg_advisory_unlock(%s)",
                        (ADVISORY_LOCK_ID,),
                    )

                logger.info(
                    "Pipeline advisory lock released"
                )
        finally:
            connection.close()


def execute_task(
    task_name,
    monitor,
    orchestration_id,
):
    if task_name == "validate":
        results = run_quality_checks()

        monitor.save_quality_results(
            orchestration_id,
            results,
        )

        summary = summarize_results(results)

        for row in results:
            logger.info(
                "%s | %s | expected=%s | actual=%s",
                row["status"],
                row["check_name"],
                row["expected"],
                row["actual"],
            )

        logger.info("Quality summary: %s", summary)

        if summary["failed"]:
            raise PipelineTaskError(
                "Data quality validation failed"
            )

        return summary

    script = SRC_DIR / TASKS[task_name]["script"]

    if not script.is_file():
        raise PipelineTaskError(
            f"Task script does not exist: {script}"
        )

    command = [
        PYTHON_EXECUTABLE,
        "-u",
        str(script),
    ]

    logger.info(
        "Executing task: %s",
        task_name,
    )

    result = subprocess.run(
        command,
        cwd=BASE_DIR,
        check=False,
    )

    if result.returncode != 0:
        raise PipelineTaskError(
            f"Task {task_name} exited with "
            f"code {result.returncode}"
        )


def run_pipeline(mode, fail_task=None):
    setup_logging()

    plan = get_execution_plan(mode)

    if fail_task is not None and fail_task not in plan:
        raise ValueError(
            "Failure task is not in execution plan"
        )

    engine = get_engine()
    monitor = PipelineMonitor(engine)

    started = time.perf_counter()

    try:
        with pipeline_lock(engine):
            orchestration_id = monitor.start_run(mode)

            logger.info(
                "Orchestration run %s | mode=%s",
                orchestration_id,
                mode,
            )

            logger.info(
                "Execution plan: %s",
                " -> ".join(plan),
            )

            completed = set()

            try:
                for position, task in enumerate(plan, 1):
                    task_id = monitor.start_task(
                        orchestration_id,
                        task,
                        position,
                    )

                    try:
                        dependencies = set(
                            TASKS[task]["dependencies"]
                        )

                        if not dependencies.issubset(
                            completed
                        ):
                            raise PipelineTaskError(
                                "Task dependencies not met"
                            )

                        if task == fail_task:
                            raise PipelineTaskError(
                                f"Intentional failure: {task}"
                            )

                        execute_task(
                            task,
                            monitor,
                            orchestration_id,
                        )

                        monitor.finish_task(
                            task_id,
                            "SUCCESS",
                        )

                        completed.add(task)

                    except Exception as exc:
                        monitor.finish_task(
                            task_id,
                            "FAILED",
                            str(exc),
                        )

                        for next_position in range(
                            position + 1,
                            len(plan) + 1,
                        ):
                            monitor.skip_task(
                                orchestration_id,
                                plan[next_position - 1],
                                next_position,
                            )

                        raise

                monitor.finish_run(
                    orchestration_id,
                    "SUCCESS",
                )

                logger.info(
                    "PIPELINE SUCCESS | run=%s | %.3fs",
                    orchestration_id,
                    time.perf_counter() - started,
                )

                return orchestration_id

            except Exception as exc:
                monitor.finish_run(
                    orchestration_id,
                    "FAILED",
                    str(exc),
                )

                logger.error(
                    "PIPELINE FAILED | run=%s | %s",
                    orchestration_id,
                    exc,
                )

                raise

    finally:
        engine.dispose()


def recover_pipeline():
    engine = get_engine()

    try:
        with pipeline_lock(engine):
            monitor = PipelineMonitor(engine)

            recovered = monitor.recover_stale_runs()

            print(
                "Recovered stale orchestration runs:",
                recovered,
            )

            return recovered

    finally:
        engine.dispose()


def main():
    setup_logging()

    parser = argparse.ArgumentParser(
        description="E-commerce ETL orchestrator"
    )

    parser.add_argument(
        "--mode",
        required=True,
        choices=[
            "full",
            "incremental",
            "validate",
            "status",
            "recover",
        ],
    )

    parser.add_argument(
        "--fail-task",
        choices=list(TASKS),
    )

    args = parser.parse_args()

    try:
        if args.mode == "status":
            engine = get_engine()

            try:
                PipelineMonitor(engine).display_status()
            finally:
                engine.dispose()

        elif args.mode == "recover":
            recover_pipeline()

        else:
            run_pipeline(
                args.mode,
                args.fail_task,
            )

    except Exception as exc:
        logger.error("%s", exc)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
