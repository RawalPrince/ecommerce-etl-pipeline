from database import get_engine
from pipeline_config import STALE_RUN_MINUTES


class PipelineMonitor:

    def __init__(self, engine):
        self.engine = engine

    def start_run(self, mode):
        with self.engine.begin() as connection:
            result = connection.exec_driver_sql(
                """
                INSERT INTO audit.orchestration_runs (
                    execution_mode, status
                )
                VALUES (%s, 'RUNNING')
                RETURNING orchestration_id
                """,
                (mode,),
            )

            return result.scalar_one()

    def finish_run(
        self,
        orchestration_id,
        status,
        error=None,
    ):
        with self.engine.begin() as connection:
            connection.exec_driver_sql(
                """
                UPDATE audit.orchestration_runs
                SET status = %s,
                    finished_at = clock_timestamp(),
                    error_message = %s
                WHERE orchestration_id = %s
                  AND status = 'RUNNING'
                """,
                (
                    status,
                    error,
                    orchestration_id,
                ),
            )

    def start_task(
        self,
        orchestration_id,
        task_name,
        task_order,
    ):
        with self.engine.begin() as connection:
            result = connection.exec_driver_sql(
                """
                INSERT INTO audit.task_runs (
                    orchestration_id,
                    task_name,
                    task_order,
                    status
                )
                VALUES (%s, %s, %s, 'RUNNING')
                RETURNING task_run_id
                """,
                (
                    orchestration_id,
                    task_name,
                    task_order,
                ),
            )

            return result.scalar_one()

    def finish_task(
        self,
        task_run_id,
        status,
        error=None,
    ):
        with self.engine.begin() as connection:
            connection.exec_driver_sql(
                """
                UPDATE audit.task_runs
                SET status = %s,
                    finished_at = clock_timestamp(),
                    duration_seconds = EXTRACT(
                        EPOCH FROM
                        clock_timestamp() - started_at
                    ),
                    error_message = %s
                WHERE task_run_id = %s
                  AND status = 'RUNNING'
                """,
                (status, error, task_run_id),
            )

    def skip_task(
        self,
        orchestration_id,
        task_name,
        task_order,
    ):
        with self.engine.begin() as connection:
            connection.exec_driver_sql(
                """
                INSERT INTO audit.task_runs (
                    orchestration_id,
                    task_name,
                    task_order,
                    status,
                    finished_at,
                    duration_seconds
                )
                VALUES (
                    %s, %s, %s, 'SKIPPED',
                    clock_timestamp(), 0
                )
                """,
                (
                    orchestration_id,
                    task_name,
                    task_order,
                ),
            )

    def save_quality_results(
        self,
        orchestration_id,
        results,
    ):
        with self.engine.begin() as connection:
            for row in results:
                connection.exec_driver_sql(
                    """
                    INSERT INTO
                        audit.orchestration_quality (
                            orchestration_id,
                            check_name,
                            expected_value,
                            actual_value,
                            status
                        )
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        orchestration_id,
                        row["check_name"],
                        str(row["expected"]),
                        str(row["actual"]),
                        row["status"],
                    ),
                )

    def recover_stale_runs(
        self,
        minutes=STALE_RUN_MINUTES,
    ):
        # Caller must hold the orchestration advisory lock.
        # Only recover orchestrator-owned audit records.

        with self.engine.begin() as connection:
            result = connection.exec_driver_sql(
                """
                UPDATE audit.orchestration_runs
                SET status = 'ABANDONED',
                    finished_at = clock_timestamp(),
                    error_message =
                        'Recovered stale orchestration run'
                WHERE status = 'RUNNING'
                  AND started_at <
                      clock_timestamp() -
                      make_interval(mins => %s)
                RETURNING orchestration_id
                """,
                (minutes,),
            )

            recovered = list(result.scalars())

            for run_id in recovered:
                connection.exec_driver_sql(
                    """
                    UPDATE audit.task_runs
                    SET status = 'ABANDONED',
                        finished_at = clock_timestamp(),
                        duration_seconds = EXTRACT(
                            EPOCH FROM
                            clock_timestamp() - started_at
                        ),
                        error_message =
                            'Parent orchestration abandoned'
                    WHERE orchestration_id = %s
                      AND status = 'RUNNING'
                    """,
                    (run_id,),
                )

        return recovered

    def display_status(self):
        with self.engine.connect() as connection:
            runs = connection.exec_driver_sql(
                """
                SELECT
                    orchestration_id,
                    execution_mode,
                    status,
                    ROUND(
                        EXTRACT(
                            EPOCH FROM
                            finished_at - started_at
                        )::numeric,
                        3
                    ) AS duration
                FROM audit.orchestration_runs
                ORDER BY orchestration_id DESC
                LIMIT 10
                """
            ).fetchall()

            print("\n===== RECENT PIPELINE RUNS =====")

            for row in runs:
                print(
                    f"Run {row[0]} | "
                    f"Mode={row[1]} | "
                    f"Status={row[2]} | "
                    f"Duration={row[3]}s"
                )

            tasks = connection.exec_driver_sql(
                """
                SELECT
                    orchestration_id,
                    task_name,
                    status,
                    duration_seconds
                FROM audit.task_runs
                ORDER BY task_run_id DESC
                LIMIT 20
                """
            ).fetchall()

            print("\n===== RECENT TASK RUNS =====")

            for row in tasks:
                print(
                    f"Run {row[0]} | "
                    f"Task={row[1]} | "
                    f"Status={row[2]} | "
                    f"Duration={row[3]}s"
                )

            quality = connection.exec_driver_sql(
                """
                SELECT status, COUNT(*)
                FROM audit.orchestration_quality
                GROUP BY status
                ORDER BY status
                """
            ).fetchall()

            print("\n===== QUALITY CHECK HISTORY =====")

            for status, count in quality:
                print(f"{status}: {count}")


if __name__ == "__main__":
    engine = get_engine()

    try:
        PipelineMonitor(engine).display_status()
    finally:
        engine.dispose()
