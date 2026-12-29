"""relay.cli — `arc relay ...` commands.

Mounted via the `arc.plugins.cli` entry point, same mechanism as every
other plugin's CLI. `prune-job-log` does a real `arc.boot()` + opens
pgdb (same reason authn's admin CLI needs a real boot, §3.13) — it
exists specifically for the no-`lineup`-installed case (as does `prune`, which
cleans up all three growing tables), where relay's own
`@arc.relay.task(cron=...)` maintenance job (relay/_maintenance.py) has
no scheduler to fire it automatically; run this by hand or from an
external cron in that case. With `lineup` installed, the same function
already runs on its own schedule — this is a manual escape hatch, not the
primary path.
"""

from __future__ import annotations

import asyncio
import warnings

import arc
import typer
from rich.console import Console

from relay._maintenance import (
    AUDIT_RETENTION_KEY,
    JOB_LOG_RETENTION_KEY,
    TRASH_RETENTION_KEY,
    prune_audit,
    prune_job_log,
    prune_trash,
    retention_days,
)

app = typer.Typer(help="Commands for the relay provider.")
console = Console()
err_console = Console(stderr=True, style="bold red")


@app.command(name="prune-job-log")
def prune_job_log_cmd(
    older_than_days: int = typer.Option(
        None,
        "--older-than-days",
        min=0,
        help="Delete _job_log rows finished before this many days ago. Defaults to the job_log_retention_days setting.",
    ),
    yes: bool = typer.Option(False, "--yes", help="Skip the confirmation prompt."),
) -> None:
    """Permanently deletes old _job_log rows (a hard delete — it's a
    "system": true table, §3.9, no soft-delete/trash for it at all)."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", arc.ArcAdvisory)
        arc.boot()
    if older_than_days is None:
        older_than_days = retention_days(JOB_LOG_RETENTION_KEY)
        if older_than_days <= 0:
            console.print(f"Nothing deleted: {JOB_LOG_RETENTION_KEY} is set to keep everything.")
            return
    if not yes:
        typer.confirm(
            f"Permanently delete every _job_log row finished more than {older_than_days} day(s) ago?",
            abort=True,
        )

    async def _run() -> int:
        await arc.pgdb.open()
        try:
            return await prune_job_log(older_than_days)
        finally:
            await arc.pgdb.close()

    deleted = asyncio.run(_run())
    console.print(f"[bold green]Deleted {deleted} row(s)[/bold green] from _job_log.")


@app.command(name="prune")
def prune_cmd(yes: bool = typer.Option(False, "--yes", "-y", help="Skip the confirmation prompt.")) -> None:
    """Permanently deletes what is older than its setting allows: finished jobs, deleted rows in the trash, and the
    change history. With lineup installed this happens every night by itself; without it, run this from the
    computer's own scheduler."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", arc.ArcAdvisory)
        arc.boot()
    what = {"finished jobs": JOB_LOG_RETENTION_KEY, "deleted rows in the trash": TRASH_RETENTION_KEY, "change history": AUDIT_RETENTION_KEY}
    for name, key in what.items():
        days = retention_days(key)
        console.print(f"  {name}: older than {days} day(s)" if days > 0 else f"  {name}: all kept ({key} is 0)")
    if not yes:
        typer.confirm("Permanently delete these?", abort=True)

    async def _run() -> tuple[int, int, int]:
        await arc.pgdb.open()
        try:
            return await prune_job_log(), await prune_trash(), sum((await prune_audit()).values())
        finally:
            await arc.pgdb.close()

    jobs, trash, history = asyncio.run(_run())
    console.print(f"[bold green]Deleted[/bold green] {jobs} finished job(s), {trash} trash entries, {history} history entries.")
