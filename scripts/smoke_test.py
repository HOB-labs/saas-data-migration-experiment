"""Check all four controller plans without database, cloud or provider calls."""
from pathlib import Path
import json
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="data-migration-plan-test-") as directory:
        project = Path(directory)
        for name in ["run_experiment.py", "experiment_policy.json", "hitl_review_ui.py", "hitl_stage_policy.py", "openai_hitl.py"]:
            shutil.copy2(ROOT / name, project / name)
        env = dict(os.environ)
        for name in list(env):
            if any(marker in name for marker in ["API_KEY", "SNOWFLAKE_", "GOOGLE_APPLICATION_CREDENTIALS", "MYSQL_PASSWORD"]):
                env.pop(name, None)
        for dataset in ["sales", "stats19"]:
            for warehouse in ["bigquery", "snowflake"]:
                command = [sys.executable, "run_experiment.py", "--non-interactive", "--dataset", dataset,
                           "--warehouse", warehouse, "--models", "TF-IDF", "--condition", "ai-only",
                           "--repetitions", "1", "--plan-only"]
                completed = subprocess.run(command, cwd=project, env=env, capture_output=True, text=True, timeout=30)
                if completed.returncode:
                    raise RuntimeError(f"Plan failed for {dataset}/{warehouse}: {completed.stderr}")
        summaries = list((project / "results/experiment").glob("*/experiment_summary.json"))
        assert len(summaries) == 4, summaries
        for path in summaries:
            summary = json.loads(path.read_text())
            assert summary["status"] == "PLANNED", summary
            assert len(summary["automatically_selected_configurations"]) == 1, summary
        print("PASS: four controller plans; no adapters or external services executed")


if __name__ == "__main__":
    main()
