"""What a batch's edits of modules the Library already has cost in compiles, found before Lean.

Lake compiles a module again when its source or one of its imports has changed. A new module
costs its own compile; an edit of a module of the Library costs the compile of every module
that imports it, directly or through others. A definition of a few lines
moved into a module that much of the Library imports costs hours of compiles, where the batch's
other edits together may cost minutes.

The final validation of a batch (LeanPlugin.validate_final_tree) therefore counts, for each
Lean file the Library has at the batch's base and the final tree changes, the modules of the
Library that are compiled again because of it: the module itself and every module of the base
that imports it in the final tree. An edit with more than `[integrator] rebuild_limit` of them
ends the validation before any Lean job is asked for, with the file, the number, the lines it
adds and removes, and whether a contribution of the batch changes that file or the edit is the
Integrator's own. The Integrator moves what was added into a new module, defers the
contribution, or keeps the edit by naming its file in `batch_validate`'s `rebuild`: the price
is then paid knowingly, and the round's details record it.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any, Iterable, Mapping, Sequence

from .mathematical_artifacts import source_module_graph
from .name_index import lean_sources
from .paths import module_name

REBUILD = ("Edits of modules the Library already has, counted before Lean ran (nothing was built): {count} "
           "more than {limit} modules of the Library behind {it}. Every module that imports an edited module, "
           "directly or through others, is compiled again: this batch's build would compile {rebuilt} modules "
           "of the Library again, besides its new ones.")
ADVICE = (
    "A declaration added to a module the Library already has costs the compile of everything behind that "
    "module; the same declaration in a new module costs one compile. Where the edit is your own (no "
    "contribution of the batch changes the file): restore the Library's file and put what you added into "
    "a new module, imported where it is needed. A helper that several contributions carry goes into a new "
    "module that they import, never into a module the Library already has. Where a contribution changes "
    "the file: if it only adds declarations there, move them into a new module, which changes no "
    "statement, or defer the contribution with that as its reason; if it changes what the module already "
    "declares, the rebuild is that contribution's price. To keep an edit as it is, call batch_validate "
    "again with `rebuild` naming its file, for example `{{\"rebuild\": [\"{example}\"]}}`.")
LISTED = 40  # Edits the reason lists one by one; details.rebuild holds them all.


def _lean_files(entries: list[dict[str, str]]) -> dict[str, str]:
    files = {item["path"]: item["sha256"] for item in entries}
    return {path: files[path] for path in lean_sources(sorted(files))}


def _lines(blobs, before: str, after: str) -> dict[str, int]:
    """How many lines the edit adds and removes, each line counted as often as it occurs."""
    try:
        old = Counter(blobs.get(before).decode("utf-8-sig").splitlines())
        new = Counter(blobs.get(after).decode("utf-8-sig").splitlines())
    except (OSError, ValueError):
        return {}
    return {"added_lines": sum((new - old).values()), "removed_lines": sum((old - new).values())}


def check(blobs, base_entries: list[dict[str, str]], final_entries: list[dict[str, str]],
          carried: Mapping[str, Sequence[str]], limit: int, accepted: Iterable[str] = ()) -> dict[str, Any]:
    """The edits of the Library's modules in a batch's final tree that have more than `limit`
    modules of the Library behind them. `carried` gives, for a path, the contributions of the
    batch that change it; an edited file none of them changes is the Integrator's own edit.
    `accepted` are the paths whose edit the Integrator keeps by name: they are listed apart and
    refuse nothing. `rebuilt` is how many modules of the Library all the edits together compile
    again. With `limit` 0 nothing is counted."""
    base, final = _lean_files(base_entries), _lean_files(final_entries)
    edited = sorted(path for path, sha in final.items() if path in base and base[path] != sha)
    finding: dict[str, Any] = {"stage": "before_lean", "limit": limit, "edited": len(edited), "rebuilt": 0,
                               "over": [], "accepted": []}
    if not edited or limit <= 0:
        return finding
    modules, dependencies = source_module_graph(blobs, final_entries)
    importers: dict[str, set[str]] = defaultdict(set)
    for module, imported in dependencies.items():
        for target in imported:
            importers[target].add(module)
    library = {module_name(path) for path in base}

    def behind(start: str) -> set[str]:
        reached: set[str] = set()
        pending = [start] if start in modules else []
        while pending:
            module = pending.pop()
            if module not in reached:
                reached.add(module)
                pending.extend(importers[module])
        return reached & library

    kept = set(accepted)
    everything: set[str] = set()
    for path in edited:
        reached = behind(module_name(path))
        everything |= reached
        if len(reached) <= limit:
            continue
        entry = {"path": path, "module": module_name(path), "modules": len(reached),
                 "contributions": sorted(carried.get(path, ())), **_lines(blobs, base[path], final[path])}
        finding["accepted" if path in kept else "over"].append(entry)
    for name in ("over", "accepted"):
        finding[name].sort(key=lambda entry: (-entry["modules"], entry["path"]))
    finding["rebuilt"] = len(everything)
    return finding


def _edit(entry: dict[str, Any]) -> str:
    text = f"- `{entry['path']}`: {entry['modules']} modules of the Library behind it"
    if "added_lines" in entry:
        text += f"; the edit adds {entry['added_lines']} and removes {entry['removed_lines']} lines"
    who = entry["contributions"]
    if not who:
        return text + "; your own edit: no contribution of the batch changes this file"
    return text + "; changed by contribution" + ("s " if len(who) > 1 else " ") + ", ".join(who[:6]) \
        + (f" and {len(who) - 6} more" if len(who) > 6 else "")


def reason(finding: dict[str, Any]) -> str:
    """What the Integrator is told about the edits of `finding` that are over the limit."""
    over = finding["over"]
    count = "1 has" if len(over) == 1 else f"{len(over)} have"
    lines = [REBUILD.format(count=count, limit=finding["limit"], it="it" if len(over) == 1 else "each of them",
                            rebuilt=finding["rebuilt"]),
             ADVICE.format(example=over[0]["path"])]
    lines += [_edit(entry) for entry in over[:LISTED]]
    if len(over) > LISTED:
        lines.append(f"- and {len(over) - LISTED} more, listed in details.rebuild.over.")
    return "\n".join(lines)
