"""Wording bound to one instance in the Library's files: what a later reader cannot resolve.

A Library file (a Lean file with its docstrings and comments, its Markdown page, a note under
`notes/`, a wiki page) outlives the instance whose workers wrote it. People read it, and so do the
workers of later instances, where Worker 36 is another worker or none and Task 6012 another task.

Only the signs that are reliable in text are looked for (`line_signs`): a worker or reviewer by
number, a task by number, an id of the instance's records (a UUID, or eight or more hexadecimal
digits with a letter and a digit after "task", "candidate", "artifact", "request" or "review"),
and an author line or credit that names workers by number. Every sign holds a digit, so a line
without one is passed over at once. The words worker, task, reviewer, revision and round have
ordinary uses in mathematics and prose, a page may quote a source, and the process told in words
("the Integrator deferred", "currently unclaimed", "draft revision 2") cannot be told from
mathematics by a pattern: the reviewers judge those. A web address is a source's, not the
instance's, and is not read.

A change is judged on what it writes (`judge`): the lines of the Lean and Markdown files it adds
or changes. A line is already there when the same line, apart from the space around it, was in
that file before, or in a file the change removes (a file moved, renamed or merged away). Wording
that the Library already has never fails a change that does not
write it; `formalizectl instance-wording` lists it (`listing`).
"""
from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from . import pools
from .errors import HubError

SCANNED_SUFFIXES = (".lean", ".md")
LISTED = 40  # Lines a reason lists one by one; details.instance_wording holds them all.
EXCERPT = 160

_DIGIT = re.compile(r"\d")
_URL = re.compile(r"\b(?:https?|ftp)://\S+|\bwww\.\S+")
# "Worker 36", "Workers 12 and 40", "Reviewer 3", "Task 6012", "Task #6012", "task 12".
_NUMBERED = re.compile(r"\b([Ww]orkers?|[Rr]eviewers?|[Tt]asks?)(?:\s*#\s*|\s+)\d+\b")
_UUID = re.compile(r"(?<![0-9A-Za-z])[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
                   r"[0-9a-fA-F]{12}(?![0-9A-Za-z])")
# A shortened id after the record it names: "candidate 3f2a9c1b", "task id `0a1bd7fb`".
_SHORT_ID = re.compile(r"\b(?:[Tt]ask|[Cc]andidate|[Aa]rtifact|[Rr]equest|[Rr]eview)s?\s+(?:[Ii][Dd]\s+)?`?"
                       r"(?=[0-9a-f]*[0-9])(?=[0-9a-f]*[a-f])[0-9a-f]{8,}\b")
# An author line ("Author: Worker 1747.", "**Authors:** Workers 12 and 40", "-- Authorship: ...")
# or a credit ("written by Worker 56", "Credit: Worker 3", "Modified by Worker 110, 14 November
# 2026: extract ...", the form of a modification notice in a file ported from an outside library).
_AUTHOR = re.compile(r"^[\W_]*(?:[Cc]o-?)?[Aa]uthor(?:s|ship)?\b|^[\W_]*[Cc]redits?\b"
                     r"|\b(?:[Aa]uthored|[Ww]ritten|[Cc]ontributed|[Cc]redit(?:ed)?|[Mm]odified|[Mm]odifications"
                     r"|[Aa]dapted|[Pp]orted|[Ee]xtracted)\s+(?:by|to)\b")

SIGNS = ("author", "worker", "task", "id")
SIGN_NAMES = {"author": "author line or credit", "worker": "worker or reviewer by number",
              "task": "task by number", "id": "id of a record"}
ADVICE = {
    "author": ("An author line or credit naming workers (`Author: Worker 1747.`, `written by Worker 56`): "
               "delete it, or the credit within a sentence. A modification notice that a ported file's licence "
               "asks for keeps its date and its change without the worker (`Modified by Worker 110, 14 November "
               "2026: extract ...` becomes `Modified in <name of the Library>, 14 November 2026: extract ...`, "
               "the name as the notices already in the Library write it). TaskHub "
               "records who submitted the work and its coauthors; the Library credits no worker."),
    "worker": ("A worker or reviewer by number (`Worker 36's module X proves`, `agreed with Worker 385, who "
               "proves the converse`): name the module, declaration or file itself (`the module X proves`); of "
               "an agreement keep the fact about the files (which file holds the other part, what the "
               "interface is)."),
    "task": ("A task by number (`staged under Task 6012`, `Task 6012 proves Y`): name the result by its Lean "
             "name or its source, say what the Library holds only where you checked it, or drop the reference."),
    "id": ("An id of a task, candidate, artifact or request: drop it, or name the declaration or file it "
           "stood for."),
}
SUBJECTS = {
    "candidate": ("this candidate",
                  "Correct these lines and submit the corrected files again with `replaces` (`stage`, or "
                  "`wiki_submit` for notes). Say what concerns this "
                  "instance (who asked, what is pending, whose draft you reused) in the introduction, messages, "
                  "your handoff or the task's shared draft, which are not Library files."),
    "batch": ("this batch",
              "Edit these lines in the combined workspace (a change of wording, not of mathematics), stage them "
              "with `batch_resolve` and validate again. What you did to the files is recorded by the "
              "publication; the files do not say it."),
    "edit": ("this edit",
             "Correct these lines in the edit's source directory and stage the edit again (`taskctl library edit "
             "stage`). The edit's summary, which its publication records, is the place to say why it was made."),
}


def scanned(path: str) -> bool:
    """Whether `path` is a file whose text a reader of the Library reads: Lean and Markdown."""
    return path.endswith(SCANNED_SUFFIXES)


def line_signs(line: str) -> list[str]:
    """The signs of instance wording in one line, in the order of SIGNS."""
    if not _DIGIT.search(line):
        return []
    text = _URL.sub(" ", line)
    named = {match.group(1).lower().rstrip("s") for match in _NUMBERED.finditer(text)}
    signs = []
    if named & {"worker", "reviewer"}:
        signs.append("author" if _AUTHOR.search(text) else "worker")
    if "task" in named:
        signs.append("task")
    if _UUID.search(text) or _SHORT_ID.search(text):
        signs.append("id")
    return signs


def _excerpt(line: str) -> str:
    text = line.strip()
    if len(text) <= EXCERPT:
        return text
    first = min((match.start() for pattern in (_NUMBERED, _UUID, _SHORT_ID) if (match := pattern.search(text))),
                default=0)
    start = max(0, first - 50)
    return ("…" if start else "") + text[start:start + EXCERPT] + ("…" if start + EXCERPT < len(text) else "")


def _signed_lines(text: str) -> list[tuple[int, str, list[str]]]:
    """(line number, the line without the space around it, its signs) for each line with a sign."""
    found = []
    for number, line in enumerate(text.splitlines(), 1):
        signs = line_signs(line)
        if signs:
            found.append((number, line.strip(), signs))
    return found


def text_findings(text: str) -> list[dict[str, Any]]:
    """Each line of `text` with a sign: its number, its signs and an excerpt."""
    return [{"line": number, "signs": signs, "text": _excerpt(line)} for number, line, signs in _signed_lines(text)]


def _text(blobs, sha: str) -> str:
    return blobs.get(sha).decode("utf-8-sig", errors="replace")


def judge(blobs, base_entries: list[dict[str, str]], final_entries: list[dict[str, str]],
          paths: Iterable[str] | None = None) -> dict[str, Any]:
    """The instance wording a change writes: each line with a sign in a Lean or Markdown file that
    `final_entries` adds or changes from `base_entries`, among `paths` when given (a candidate's
    publication paths), unless the same line was in that file before or in a file the change
    removes. `earlier` counts the lines with a sign that were already there."""
    base = {item["path"]: item["sha256"] for item in base_entries}
    final = {item["path"]: item["sha256"] for item in final_entries}
    considered = set(paths) if paths is not None else base.keys() | final.keys()
    changed = sorted(path for path in considered if scanned(path) and path in final and base.get(path) != final[path])
    finding: dict[str, Any] = {"files": len(changed), "lines": [], "earlier": 0}
    if not changed:
        return finding
    moved_away: set[str] = set()
    for path in sorted(considered):
        if scanned(path) and path in base and path not in final:
            moved_away.update(line for _, line, _ in _signed_lines(_text(blobs, base[path])))
    for path in changed:
        found = _signed_lines(_text(blobs, final[path]))
        if not found:
            continue
        before = {line for _, line, _ in _signed_lines(_text(blobs, base[path]))} if path in base else set()
        for number, line, signs in found:
            if line in before or line in moved_away:
                finding["earlier"] += 1
            else:
                finding["lines"].append({"path": path, "line": number, "signs": signs, "text": _excerpt(line)})
    return finding


def enabled(hub) -> bool:
    """Whether changes are judged (`[repository] instance_wording`, on unless the project turns it off)."""
    return bool(getattr(getattr(getattr(hub, "config", None), "repository", None), "instance_wording", True))


def base_entries(hub, commit: str) -> list[dict[str, str]]:
    """The files of the Library at `commit`. A failure to read them says nothing about the change
    judged against them: it is an OSError, which leaves the check unavailable."""
    try:
        return hub.blobs.get_json(hub._repository().snapshot(commit, hub.blobs))["files"]
    except (ValueError, KeyError, TypeError, HubError) as error:
        raise OSError(f"The Library at {commit} could not be read: {error}") from error


async def candidate_finding(hub, artifact: dict[str, Any]) -> dict[str, Any] | None:
    """What a staged candidate writes into the Library (judge): its publication paths, from the
    Library base its worker started from to its snapshot. None where the check is off or nothing of
    the candidate reaches the Library through a recorded base."""
    repository = artifact.get("repository") or {}
    commit, paths, snapshot = repository.get("base_commit"), repository.get("paths"), artifact.get("snapshot")
    if not enabled(hub) or not commit or not paths or not snapshot or not callable(getattr(hub, "_repository", None)):
        return None

    def judged() -> dict[str, Any]:
        return judge(hub.blobs, base_entries(hub, commit), hub.blobs.get_json(snapshot)["files"], paths=paths)
    return await pools.run(pools.SOURCES, judged)


def reason(finding: dict[str, Any], subject: str) -> str:
    """What the author of a candidate (`subject` "candidate"), the Integrator ("batch") or the operator
    staging a Library edit ("edit") is told."""
    lines = finding["lines"]
    who, remedy = SUBJECTS[subject]
    count = f"{len(lines)} line" + ("s" if len(lines) != 1 else "")
    text = [f"Wording bound to this instance in {count} that {who} adds or changes in Library files. A Library "
            "file (a Lean file with its docstrings and comments, its Markdown page, a note, a wiki page) is read by "
            "people and by the workers of later instances, where these workers, tasks and ids are others or none. "
            "Write instead what stays true without this instance:"]
    present = {sign for line in lines for sign in line["signs"]}
    text += ["- " + ADVICE[sign] for sign in SIGNS if sign in present]
    text.append(remedy + " Lines that were already in these files are not judged.")
    for line in lines[:LISTED]:
        names = ", ".join(SIGN_NAMES[sign] for sign in line["signs"])
        text.append(f"- {line['path']} line {line['line']} ({names}): {line['text']}")
    if len(lines) > LISTED:
        text.append(f"- and {len(lines) - LISTED} more, listed in details.instance_wording.")
    return "\n".join(text)


def area(path: str, lean_stems: set[str]) -> str:
    """Where a file sits, for the operator's counts: a page beside a Lean file, a Lean file, a note,
    a wiki page, or other Markdown."""
    if path.endswith(".lean"):
        return "lean"
    if path[:-3] in lean_stems:
        return "page"
    if path.startswith("notes/"):
        return "notes"
    if path.startswith("wiki/"):
        return "wiki"
    return "markdown"


def listing(paths: Iterable[str], bodies: Iterable[tuple[str, bytes]], *, files: bool = True) -> dict[str, Any]:
    """For the operator (formalizectl instance-wording): every Lean and Markdown file of a tree
    whose text has a sign, with counts by area and by sign. `paths` are the tree's files; `bodies`
    yields the scanned ones' contents, each once."""
    every = list(paths)
    lean_stems = {path[:-5] for path in every if path.endswith(".lean")}
    areas = ("page", "lean", "notes", "wiki", "markdown")
    by_area = {name: {"files": 0, "with_wording": 0, "lines": 0} for name in areas}
    by_sign = dict.fromkeys(SIGNS, 0)
    listed = []
    for path, body in bodies:
        if not scanned(path):
            continue
        where = area(path, lean_stems)
        by_area[where]["files"] += 1
        found = text_findings(body.decode("utf-8-sig", errors="replace"))
        if not found:
            continue
        by_area[where]["with_wording"] += 1
        by_area[where]["lines"] += len(found)
        for item in found:
            for sign in item["signs"]:
                by_sign[sign] += 1
        if files:
            listed.append({"path": path, "area": where, "lines": found})
    result: dict[str, Any] = {
        "files": len(every), "scanned": sum(entry["files"] for entry in by_area.values()),
        "with_wording": sum(entry["with_wording"] for entry in by_area.values()),
        "lines": sum(entry["lines"] for entry in by_area.values()),
        "lines_by_sign": by_sign, "by_area": by_area}
    if files:
        result["listed"] = sorted(listed, key=lambda entry: entry["path"])
    return result


def library_listing(project: Path, *, directory: Path | None = None, files: bool = True) -> dict[str, Any]:
    """The listing of the instance's last published Library, read from its repository without
    changing anything (TaskHub and the Lean service may be running); or of `directory`, a tree on
    disk such as a core bundle's `library/` or a checkout, whose hidden directories are skipped."""
    from contextlib import closing

    from .core_transfer import commit_entries, commit_files, published_library

    if directory is not None:
        root = directory.resolve()
        paths = sorted(path.relative_to(root).as_posix() for path in root.rglob("*")
                       if path.is_file() and not path.is_symlink()
                       and not any(part.startswith(".") for part in path.relative_to(root).parts))
        read = ((path, (root / path).read_bytes()) for path in paths if scanned(path))
        return {"directory": str(root), **listing(paths, read, files=files)}
    repository, commit = published_library(project)
    if commit is None:
        raise ValueError("The project has no published Library")
    entries = commit_entries(repository, commit)
    with closing(commit_files(repository, [(path, obj) for path, obj in entries if scanned(path)])) as bodies:
        return {"commit": commit, **listing([path for path, _ in entries], bodies, files=files)}
