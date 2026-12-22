"""
Write the public status page of the nightly statistics job.

nightly.sh runs this last. The lab portal reads the page every hour and posts to
Discord when the status turns bad or the last success gets too old. The page is
public, so it holds counts and a SLURM job number only, never error text.
"""

import argparse
import json
import os
from datetime import datetime
from itertools import pairwise
from pathlib import Path

STATUS_PAGE = "/project/shefflab/www/mobot/job_status.json"
DETAIL_URL = (
    "https://github.com/databio/lab.databio.org/blob/master/mobot/MONITORING.md"
)

STUCK_ABOVE = 100  # a few failing files stay in "waiting" until their third date
STUCK_RUNS = 3
BACKLOG_ABOVE = 100_000  # ten nights of work
MANY_NEW_FAILURES = 20


def read_history(path: Path) -> list[dict]:
    """Read the runs, oldest first. Lines cut off by a crash are skipped."""
    runs = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                runs.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return runs


def waiting(run: dict) -> int | None:
    """Files that lack statistics and are not known bad, or None if unknown."""
    if run.get("still_missing") is None or run.get("known_bad") is None:
        return None
    return run["still_missing"] - run["known_bad"]


def counts_text(run: dict) -> str:
    left = waiting(run)
    done = run.get("written" if run.get("saved") else "computed")
    if left is None or done is None:
        return "counts unknown"
    verb = "done" if run.get("saved") else "calculated but not saved"
    return (
        f"{done:,} files {verb}, {left:,} waiting, {run['known_bad']:,} known bad files"
    )


def find_problems(runs: list[dict], tonight: dict, note: str) -> list[str]:
    """Reasons to call a run that exited 0 degraded."""
    problems = [note] if note else []
    left = waiting(tonight)
    if left is not None:
        if left > BACKLOG_ABOVE:
            problems.append(
                "too many files are waiting, run the plan 2 batch "
                "(bedbase_stats_backlog_plan_v1.md)"
            )
        known = [n for n in map(waiting, runs) if n is not None]
        recent = known[-(STUCK_RUNS + 1) :]  # each run against the one before it
        if (
            left > STUCK_ABOVE
            and len(recent) == STUCK_RUNS + 1
            and all(now >= before for before, now in pairwise(recent))
        ):
            problems.append(
                f"the number waiting has not gone down in {STUCK_RUNS} runs"
            )
    failed, tried = tonight.get("new_failures") or 0, tonight.get("tried") or 0
    if failed >= MANY_NEW_FAILURES and failed > 0.1 * tried:
        problems.append(f"{failed:,} of {tried:,} files failed for the first time")
    return problems


def build_page(runs: list[dict], started_at: str, exit_code: int, note: str) -> dict:
    # A run that was killed leaves no line in the history
    start = datetime.fromisoformat(started_at)
    tonight = next(
        (r for r in runs[-1:] if datetime.fromisoformat(r["started_at"]) >= start), {}
    )
    if exit_code:
        status = "failed"
        problems = [f"the run failed with exit code {exit_code}"]
        problems += [note] if note else []
    else:
        problems = find_problems(runs, tonight, note)
        status = "degraded" if problems else "ok"

    summary = counts_text(tonight)
    slurm_job = os.environ.get("SLURM_JOB_ID")
    if problems:
        reasons = "; ".join(problems)
        summary = (
            f"{reasons[0].upper()}{reasons[1:]}. {summary[0].upper()}{summary[1:]}"
        )
        if slurm_job:
            summary += f". SLURM job {slurm_job}"
    successes = [r["finished_at"] for r in runs if r["exit_code"] == 0]
    job = {
        "job": "bedbase-fill-stats",
        "label": "BEDbase statistics",
        "status": status,
        "last_success_at": successes[-1] if successes else None,
        "expected_every_hours": 30,
        "summary": summary,
        "slurm_job": slurm_job,
        "detail_url": DETAIL_URL,
    }
    return {"jobs": [job]}


def write_page(page: dict, path: Path) -> None:
    """Write under another name, then rename, so no reader sees half a page."""
    temporary = path.with_name(f"{path.name}.tmp")
    temporary.write_text(json.dumps(page, indent=2) + "\n", encoding="utf-8")
    temporary.chmod(0o644)  # the web server reads it as another user
    temporary.replace(path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True, help="has history.jsonl")
    parser.add_argument("--started-at", required=True, help="when nightly.sh started")
    parser.add_argument("--exit-code", type=int, required=True)
    parser.add_argument("--note", default="", help="a problem with the build")
    parser.add_argument("--output", type=Path, default=Path(STATUS_PAGE))
    args = parser.parse_args()

    runs = read_history(args.state / "history.jsonl")
    page = build_page(runs, args.started_at, args.exit_code, args.note)
    write_page(page, args.output)
    print(json.dumps(page["jobs"][0]))


if __name__ == "__main__":
    main()
