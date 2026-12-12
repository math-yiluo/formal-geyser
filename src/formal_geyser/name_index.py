"""The names the Library's compiled modules declare, kept for the Library trees the Integrator's
builds compiled, and the names of the environment's dependencies.

The Lean service reads them after an Integrator's build (lean_tools/ModuleNames.lean): every
module of the built tree, each by itself, and every module of the toolchain's libraries and of
the registered libraries (Mathlib and the pinned packages). It writes

- `trees/<tree>.sqlite3`: for one tree, named by the digest of its Lean sources (the check's
  `sources_sha256`), each module's names that are not internal, which of them are theorems,
  and every name Lean's import would refuse because two modules declare it;
- `dependencies.sqlite3`: the dependencies' names, once for the environment;

in `.task-based/objects/lake/names/<environment>/` beside the blob store, where no sandboxed
process writes. TaskHub reads them before the next Integrator's build: the names of the
Library as it stands, without Lean.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from collections.abc import Iterable
from contextlib import closing
from pathlib import Path
from typing import Any
from uuid import uuid4

from .coordination.storage import digest

NAMES_PROTOCOL = "task-based-lean-names@1"
INDEX_VERSION = 1
# The tree indexes kept, the most recently written or read first: the current Library's, which
# every check before a build reads, and those of the latest builds.
KEPT_TREES = 6
# Toolchain libraries a Library module can import; the toolchain's executables (LakeMain,
# LeanChecker, ...) each declare `main` and are no library.
TOOLCHAIN_ROOTS = ("Init", "Std", "Lean", "Lake")


def partition(environment: dict) -> str:
    """The directory of one environment's names: the digest of its record, as checks carry it."""
    return digest(environment)[:24]


def names_root(blobs_root: str | Path, environment: dict) -> Path:
    return Path(blobs_root).parent / "lake" / "names" / partition(environment)


def lean_sources(paths: Iterable[str]) -> list[str]:
    """The paths of the Lean sources a build compiles (lean_service.executor._lean_paths)."""
    return [path for path in paths if path.endswith(".lean") and path != "lakefile.lean"
            and not any(part.startswith(".") for part in path.split("/"))]


def tree_key(files: dict[str, str]) -> str:
    """The digest of a tree's Lean sources by path and SHA-256: the `sources_sha256` the Lean
    service computes for a check of that tree (executor.prepared_sources)."""
    return digest({path: files[path] for path in lean_sources(sorted(files))})


def tree_path(root: Path, tree: str) -> Path:
    return root / "trees" / f"{tree}.sqlite3"


def dependency_path(root: Path) -> Path:
    return root / "dependencies.sqlite3"


def name_parts(name: str) -> list[str]:
    """A name's components as Name.toString writes them: `«»` components may hold dots."""
    parts: list[str] = []
    current: list[str] = []
    quoted = False
    for character in name:
        if character == "«":
            quoted = True
        elif character == "»":
            quoted = False
        if character == "." and not quoted:
            parts.append("".join(current))
            current = []
        else:
            current.append(character)
    parts.append("".join(current))
    return parts


def internal(name: str) -> bool:
    """Lean's Name.isInternal: a component begins with `_`."""
    return any(part.startswith("_") for part in name_parts(name))


def fold(clashes: dict[str, list[str]]) -> list[dict[str, Any]]:
    """Each clashing name that no shorter clashing name with the same declaring modules contains,
    with the number of such names it contains: a structure declared twice brings its
    constructors, projections and recursors twice too."""
    sets = {name: frozenset(modules) for name, modules in clashes.items()}
    roots: dict[str, dict[str, Any]] = {}
    root_of: dict[str, str] = {}
    # Shorter names first, so that a name's clashing prefixes have their roots already.
    for name in sorted(sets, key=lambda item: (len(name_parts(item)), item)):
        parts = name_parts(name)
        parent = next((prefix for prefix in (".".join(parts[:end]) for end in range(1, len(parts)))
                       if sets.get(prefix) == sets[name]), None)
        if parent is None:
            root_of[name] = name
            roots[name] = {"name": name, "modules": sorted(sets[name])}
        else:
            root = root_of[name] = root_of[parent]
            roots[root]["derived"] = roots[root].get("derived", 0) + 1
    return [roots[name] for name in sorted(roots)]


def _write_names(path: Path, meta: dict[str, Any], rows: dict[str, tuple[list[str], list[str]]],
                 clashes: dict[str, list[str]] | None) -> None:
    """Write one index whole, beside its place, and move it there."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    temporary.unlink(missing_ok=True)
    try:
        with closing(sqlite3.connect(temporary)) as connection:
            connection.executescript(
                "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;"
                "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);"
                "CREATE TABLE modules(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);"
                "CREATE TABLE names(name TEXT NOT NULL, module INTEGER NOT NULL, theorem INTEGER NOT NULL,"
                " PRIMARY KEY(name, module)) WITHOUT ROWID;"
                "CREATE TABLE clashes(name TEXT PRIMARY KEY, modules TEXT NOT NULL) WITHOUT ROWID;")
            connection.executemany("INSERT INTO meta VALUES(?,?)",
                                   [(key, json.dumps(value)) for key, value in sorted(meta.items())])
            ids = {module: number for number, module in enumerate(sorted(rows), 1)}
            connection.executemany("INSERT INTO modules VALUES(?,?)", [(number, module) for module, number in ids.items()])
            connection.executemany(
                "INSERT OR IGNORE INTO names VALUES(?,?,?)",
                sorted((name, ids[module], theorem)
                       for module, (theorems, others) in rows.items()
                       for theorem, names in ((1, theorems), (0, others)) for name in names))
            if clashes:
                connection.executemany("INSERT INTO clashes VALUES(?,?)",
                                       [(name, json.dumps(sorted(modules))) for name, modules in sorted(clashes.items())])
            connection.commit()
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _prune(root: Path, keep: Path) -> None:
    """Keep the KEPT_TREES tree indexes last written or read, `keep` among them."""
    try:
        indexes = sorted((entry for entry in (root / "trees").glob("*.sqlite3")),
                         key=lambda entry: entry.stat().st_mtime, reverse=True)
    except OSError:
        return
    for entry in indexes[KEPT_TREES:]:
        if entry != keep:
            entry.unlink(missing_ok=True)


def record_names(output: str, request: str, root: str, tree: str, snapshot: str | None) -> dict[str, Any]:
    """Read the helper's result `output` for `request` and keep it: the tree index of `tree`,
    and the dependencies' index when the helper listed them. The summary a check reports: the
    counts, and each clash that involves a module of the tree, folded (fold). Raises ValueError
    for an incomplete or malformed result. Runs in a bookkeeping process (offload)."""
    asked = json.loads(Path(request).read_text(encoding="utf-8"))
    dependencies = set(asked["dependencies"])
    modules: dict[str, tuple[list[str], list[str]]] = {}
    listed: dict[str, tuple[list[str], list[str]]] = {}
    clashes: dict[str, list[str]] = {}
    final = None
    with open(output, encoding="utf-8") as stream:
        for line in stream:
            if final is not None:
                raise ValueError("The names helper wrote past its last line")
            item = json.loads(line)
            if "module" in item:
                modules[item["module"]] = (list(item["theorems"]), list(item["others"]))
            elif "dependency" in item:
                listed[item["dependency"]] = (list(item["theorems"]), list(item["others"]))
            elif "clash" in item:
                clashes[item["clash"]] = [str(module) for module in item["modules"]]
            elif item.get("protocol") == NAMES_PROTOCOL and item.get("verdict") == "read":
                final = item
            else:
                raise ValueError("The names helper wrote an unknown line")
    if final is None or final.get("modules") != len(asked["modules"]) or set(modules) != set(asked["modules"]):
        raise ValueError("The names helper's result is incomplete")
    if asked.get("list_dependencies") and set(listed) != dependencies:
        raise ValueError("The names helper did not list every dependency")
    ours = {name: found for name, found in clashes.items() if not set(found) <= dependencies}
    place = Path(root)
    index: dict[str, Any] = {}
    meta = {"version": INDEX_VERSION, "tree": tree, "snapshot": snapshot, "written_at": time.time(),
            "modules": len(modules), "names": final.get("names"), "dependency_modules": len(dependencies)}
    try:
        _write_names(tree_path(place, tree), meta, modules, ours)
        _prune(place, tree_path(place, tree))
        index["tree"] = "written"
    except (OSError, sqlite3.Error) as error:
        index["tree"] = f"not written: {error}"
    if asked.get("list_dependencies"):
        try:
            _write_names(dependency_path(place), {"version": INDEX_VERSION, "written_at": time.time(),
                                                  "modules": len(listed)}, listed, None)
            index["dependencies"] = "written"
        except (OSError, sqlite3.Error) as error:
            index["dependencies"] = f"not written: {error}"
    return {"tree": tree, "modules": len(modules), "names": final.get("names"),
            "dependency_modules": len(dependencies), "clashes": fold(ours),
            "dependency_clashes": len(clashes) - len(ours), "index": index}


def dependency_modules(blobs_root: str, environment: dict, toolchain_library: str) -> list[str]:
    """The modules of the environment's registered libraries, from their manifests in the blob
    store at `blobs_root`, and of the toolchain's libraries (TOOLCHAIN_ROOTS) found in
    `toolchain_library`. Runs in a bookkeeping process (offload)."""
    from .coordination.storage import BlobStore

    blobs = BlobStore(Path(blobs_root))
    found: set[str] = set()
    for root in environment.get("library_roots", []):
        for item in blobs.get_json(root["manifest_sha256"])["files"]:
            if item["path"].endswith(".olean"):
                found.add(item["path"][:-len(".olean")].replace("/", "."))
    top = Path(toolchain_library)
    for base, directories, names in os.walk(top):
        relative = os.path.relpath(base, top).replace(os.sep, "/")
        if relative == ".":
            directories[:] = [name for name in directories if name in TOOLCHAIN_ROOTS]
            prefix = ""
        else:
            prefix = relative.replace("/", ".") + "."
        for name in names:
            stem = name[:-len(".olean")] if name.endswith(".olean") else None
            if stem and (prefix or stem in TOOLCHAIN_ROOTS):
                found.add(prefix + stem)
    return sorted(found)


class Index:
    """One index, read-only: who declares a name, and the clashes it recorded."""

    def __init__(self, path: Path):
        self.path = path
        self._connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)

    def __enter__(self) -> "Index":
        return self

    def __exit__(self, *_: object) -> None:
        self._connection.close()

    def meta(self) -> dict[str, Any]:
        return {key: json.loads(value) for key, value in self._connection.execute("SELECT key,value FROM meta")}

    def declarers(self, name: str) -> list[tuple[str, bool]]:
        """The modules that declare `name`, and whether it is a theorem in each."""
        return [(module, bool(theorem)) for module, theorem in self._connection.execute(
            "SELECT m.name,n.theorem FROM names n JOIN modules m ON m.id=n.module WHERE n.name=? ORDER BY m.name",
            (name,))]

    def clash(self, name: str) -> list[str] | None:
        """The modules of a clash this index recorded for `name`, or None."""
        row = self._connection.execute("SELECT modules FROM clashes WHERE name=?", (name,)).fetchone()
        return None if row is None else list(json.loads(row[0]))

    def clashes(self) -> dict[str, list[str]]:
        return {name: list(json.loads(modules)) for name, modules in
                self._connection.execute("SELECT name,modules FROM clashes ORDER BY name")}


def open_index(path: Path, *, touch: bool = False) -> Index | None:
    """The index at `path`, or None when there is none or it cannot be read. `touch` marks it as
    read, so that pruning keeps it."""
    if not path.is_file():
        return None
    try:
        index = Index(path)
        if index.meta().get("version") != INDEX_VERSION:
            index.__exit__()
            return None
    except (OSError, sqlite3.Error, ValueError):
        return None
    if touch:
        try:
            os.utime(path)
        except OSError:
            pass
    return index


def library_duplicates(project_root: Path) -> dict[str, Any]:
    """For the operator (formalizectl duplicate-names): every tree index, the most recent first,
    and the duplicate names of the most recent, folded."""
    base = Path(project_root) / ".task-based" / "objects" / "lake" / "names"
    trees = sorted(base.glob("*/trees/*.sqlite3"), key=lambda entry: entry.stat().st_mtime, reverse=True)
    listed = []
    latest = None
    for path in trees:
        index = open_index(path)
        if index is None:
            continue
        with index:
            meta, clashes = index.meta(), index.clashes()
        entry = {"tree": meta.get("tree"), "snapshot": meta.get("snapshot"), "written_at": meta.get("written_at"),
                 "modules": meta.get("modules"), "names": meta.get("names"),
                 "duplicate_names": len(fold(clashes)), "environment": path.parent.parent.name}
        listed.append(entry)
        if latest is None:
            latest = {**entry, "duplicates": fold(clashes)}
    return {"indexes": listed, "latest": latest}
