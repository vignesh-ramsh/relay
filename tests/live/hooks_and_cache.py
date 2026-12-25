"""A plugin's hooks file: every event reaches its function; and the cache, in Redis and without it."""

import asyncio
from pathlib import Path

import arc
from arc.testing import run_checks

HOOKS = """import arc

seen = []


def note(event):
    async def hook(ctx):
        seen.append(event)
        if event == "after_save" and ctx.new["title"] == "refused":
            raise ValueError("refused")

    return hook


for event in ("validate", "before_save", "after_save", "before_delete", "after_delete", "after_commit", "on_rollback"):
    getattr(arc.relay, event)(note(event))
"""


async def hooks(check):
    folder = Path("hooks")
    folder.mkdir()
    (folder / "TrialNote.py").write_text(HOOKS)
    arc.relay.register_hooks(folder)
    from sys import modules

    seen = next(module for name, module in modules.items() if name.startswith("_arc_relay_hooks_") and name.endswith("_trialnote")).seen

    note = await arc.relay.save("trialnote", {"title": "one"})
    check("save", seen == ["validate", "before_save", "after_save", "after_commit"], seen)
    seen.clear()
    await arc.relay.delete("trialnote", note["id"])
    check("delete", seen == ["before_delete", "after_delete", "after_commit"], seen)
    seen.clear()
    try:
        await arc.relay.save("trialnote", {"title": "refused"})
    except ValueError:
        pass
    left = await arc.relay.count("trialnote", {"title": "refused"})
    check("a hook that fails undoes the save", (seen, left) == (["validate", "before_save", "after_save", "on_rollback"], 0), (seen, left))
    seen.clear()
    await arc.relay.save("trialnote", {"title": "quiet"}, skip_hooks=True)
    check("skip_hooks", seen == [], seen)

    listed = [row for row in arc.relay.hooks() if row["table"] == "trialnote"]
    got = [row["event"] for row in listed], {Path(row["file"]).name for row in listed}, {row["position"] for row in listed}
    events = ["after_commit", "after_delete", "after_save", "before_delete", "before_save", "on_rollback", "validate"]
    check("hooks() lists them all with their file", got == (events, {"TrialNote.py"}, {1}), got)
    try:
        arc.relay.before_save(lambda ctx: None)
        got = None
    except RuntimeError as error:
        got = str(error)
    check("a hook decorator outside a hooks file is refused", got and "register_hooks" in got, got)


async def cache(check, where):
    await arc.relay.cache_set("k", {"a": [1, "é"]})
    check(f"cache {where}: read back", await arc.relay.cache_get("k") == {"a": [1, "é"]}, await arc.relay.cache_get("k"))
    await arc.relay.cache_delete("k")
    await arc.relay.cache_delete("never set")
    check(f"cache {where}: deleted", await arc.relay.cache_get("k") is None)
    await arc.relay.cache_set("short", 1, ex=1)
    before = await arc.relay.cache_get("short")
    await asyncio.sleep(1.2)
    got = before, await arc.relay.cache_get("short")
    check(f"cache {where}: gone after its time", got == (1, None), got)


async def main(check):
    await hooks(check)
    await cache(check, "in Redis")
    redix, arc.relay._redix = arc.relay._redix, None
    try:
        await cache(check, "in the process")
    finally:
        arc.relay._redix = redix
    report = await arc.relay.health()
    check("health report", report["ok"] and report["hooks_registered"] >= 7 and report["cache_lock_backend"] == "redix", report)


run_checks(main)
