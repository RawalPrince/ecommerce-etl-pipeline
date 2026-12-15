import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = BASE_DIR / "src"
LOG_DIR = BASE_DIR / "logs"

EXPECTED_DATABASE = "ecommerce_dw"

ADVISORY_LOCK_ID = 82615001

STALE_RUN_MINUTES = 60

PYTHON_EXECUTABLE = sys.executable

TASKS = {
    "extract": {
        "script": "extract.py",
        "dependencies": [],
    },
    "transform": {
        "script": "transform.py",
        "dependencies": ["extract"],
    },
    "load": {
        "script": "audit_logger.py",
        "dependencies": ["transform"],
    },
    "incremental": {
        "script": "reliability_load.py",
        "dependencies": [],
    },
    "validate": {
        "script": None,
        "dependencies": [],
    },
}

PIPELINE_MODES = {
    "full": [
        "extract",
        "transform",
        "load",
        "validate",
    ],
    "incremental": [
        "incremental",
        "validate",
    ],
    "validate": [
        "validate",
    ],
}


def get_execution_plan(mode):
    if mode not in PIPELINE_MODES:
        raise ValueError(
            f"Unsupported execution mode: {mode}"
        )

    plan = PIPELINE_MODES[mode].copy()
    completed = set()

    for task in plan:
        if task not in TASKS:
            raise ValueError(f"Unknown task: {task}")

        dependencies = TASKS[task]["dependencies"]

        missing = set(dependencies) - completed

        if missing:
            raise ValueError(
                f"Missing dependencies for {task}: "
                f"{sorted(missing)}"
            )

        completed.add(task)

    return plan
