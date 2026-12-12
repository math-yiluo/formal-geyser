"""Duplicate declaration names in an Integrator's batch, found before Lean and after the build.

Two modules that do not import each other can each declare one name and each compile, but no
file can import both (Lean's import stops with "environment already contains"), so the Lean
build of a batch does not see such a duplicate. A Library that holds such
names, most often instances without a name, cannot be imported whole.

The final validation of a batch (LeanPlugin.validate_final_tree) checks twice:

- **Before Lean** (check_before_lean): the names the batch's new and changed Lean files declare
  by name (declared_names), against each other, against the Library's names as its last
  Integrator build recorded them (name_index), and against the dependencies' names. A duplicate
  ends the validation there: no Lean job is asked for.
- **After the build** (judge_compiled): the names the Lean service read from every compiled
  module of the final tree and of the dependencies, which also holds what the text cannot show
  (instances without a name above all), before the batch can be published.

A batch is judged on the duplicates it brings: a name that more than one module would declare
after it, unless the same modules already clashed on it before it (the Library's duplicates
elsewhere are repaired apart and listed for the operator by `formalizectl duplicate-names`).
Lean's import accepts one theorem twice, so declarations that may be theorems are compared only
from the compiled modules, as Lean compares them.
"""
from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Any

from .declared_names import Declared, declared_names, unnamed_instances
from .mathematical_artifacts import source_module_graph
from .name_index import dependency_path, lean_sources, open_index, tree_key, tree_path
from .paths import module_name, module_path

EXPLANATION = (
    "Two modules that do not import each other can each declare the same name and each compile, but no "
    "file can then import both (Lean stops with \"environment already contains\"), and the Library could "
    "no longer be imported whole. Keep one declaration of each name: rename one of them, remove one, or "
    "move the declaration into a file both import. An instance without a name, a `local instance` too, "
    "is named after its type (`instance : Foo Bool` declares `instFooBool`), so the same instance written "
    "in two files clashes: declare it once in a file both import, make each copy private to its file "
    "(`private local instance`), or give each copy its own name (`instance instFooBoolHere : Foo Bool`).")
BEFORE_LEAN = ("Duplicate declaration names, read from the batch's Lean files before Lean ran (nothing was "
               "built): {count} would be declared by more than one module of the Library after this batch.")
AFTER_BUILD = ("Duplicate declaration names, read from the compiled modules after the build: {count} would be "
               "declared by more than one module of the Library after this batch.")
RENAMED = ("A module this batch does not change can still declare a new name: an instance without a name is "
           "named after its type and after the names its imports already hold, so a change to what it "
           "imports can rename it.")
UNREADABLE = ("The names of the compiled modules could not be read, so the batch cannot be checked for "
              "duplicate declaration names: {reason}")
LISTED = 40  # Duplicates the reason lists one by one; details.duplicate_names holds them all.

WHERE = {"batch": "this batch", "library": "in the Library", "dependency": "a dependency"}


def _lean_files(entries: list[dict[str, str]]) -> dict[str, str]:
    files = {item["path"]: item["sha256"] for item in entries}
    return {path: files[path] for path in lean_sources(sorted(files))}


def _source(blobs, sha: str) -> str | None:
    try:
        return blobs.get(sha).decode("utf-8-sig")
    except (OSError, ValueError):
        return None


class _Texts:
    """The names that project files declare by name, each file read once."""

    def __init__(self, blobs, files: dict[str, str]):
        self.blobs, self.files = blobs, files
        self._read: dict[str, tuple[list[Declared], list[int]]] = {}

    def of(self, path: str) -> tuple[list[Declared], list[int]]:
        if path not in self._read:
            text = _source(self.blobs, self.files[path]) if path in self.files else None
            self._read[path] = ((declared_names(text), unnamed_instances(text)) if text is not None else ([], []))
        return self._read[path]

    def line(self, path: str, name: str) -> int | None:
        return next((item.line for item in self.of(path)[0] if item.name == name), None)


def _declaration(texts: _Texts, module: str, name: str, where: str, *, line: int | None = None) -> dict[str, Any]:
    entry: dict[str, Any] = {"module": module, "where": where}
    if where == "dependency":
        return entry
    path = module_path(module)
    entry["path"] = path
    found = line if line is not None else texts.line(path, name)
    if found is not None:
        entry["line"] = found
    elif (instances := texts.of(path)[1]):
        entry["unnamed_instances"] = instances
    return entry


def _downstream(blobs, final_entries: list[dict[str, str]], changed: set[str]) -> set[str]:
    """The changed modules and every module that imports one of them: Lake compiles these again,
    and an instance without a name among them may be named otherwise after the batch."""
    modules, dependencies = source_module_graph(blobs, final_entries)
    importers: dict[str, set[str]] = defaultdict(set)
    for module, imported in dependencies.items():
        for target in imported:
            importers[target].add(module)
    reached, pending = set(), [module for module in changed if module in modules]
    while pending:
        module = pending.pop()
        if module not in reached:
            reached.add(module)
            pending.extend(importers[module])
    return reached


def check_before_lean(blobs, base_entries: list[dict[str, str]], final_entries: list[dict[str, str]],
                      root: Path | None) -> dict[str, Any]:
    """The duplicates the batch's new and changed Lean files bring, as far as their text shows
    them: against each other, the Library's names at the batch's base (`root`'s index of that
    tree, when a build recorded one) and the dependencies' names. A module the batch changes, or
    that imports one it changes, is compared only by its new text: its compiled names may change.
    Two declarations that may both be theorems are left to the check after the build."""
    base, final = _lean_files(base_entries), _lean_files(final_entries)
    changed = sorted(path for path, sha in final.items() if base.get(path) != sha)
    finding: dict[str, Any] = {"stage": "before_lean", "files": len(changed), "duplicates": []}
    if not changed:
        return finding
    texts = _Texts(blobs, final)
    # By name: each declaration as (module, where, may be a theorem, line).
    declared: dict[str, list[tuple[str, str, bool, int | None]]] = defaultdict(list)
    for path in changed:
        for item in texts.of(path)[0]:
            declared[item.name].append((module_name(path), "batch", item.maybe_theorem, item.line))
    removed = {module_name(path) for path in base if path not in final}
    affected = _downstream(blobs, final_entries, {module_name(path) for path in changed})
    library = open_index(tree_path(root, tree_key(base)), touch=True) if root is not None else None
    dependencies = open_index(dependency_path(root)) if root is not None else None
    finding["library_index"] = "read" if library is not None else "none recorded for this Library"
    finding["dependency_index"] = "read" if dependencies is not None else "none recorded for this environment"
    try:
        for name in sorted(declared):
            found = list(declared[name])
            if library is not None:
                found += [(module, "library", theorem, None) for module, theorem in library.declarers(name)
                          if module not in affected and module not in removed]
            if dependencies is not None:
                found += [(module, "dependency", theorem, None) for module, theorem in dependencies.declarers(name)]
            if not any(first[1] == "batch" and first[0] != second[0] and not (first[2] and second[2])
                       for first in found for second in found):
                continue
            finding["duplicates"].append({"name": name, "declarations": [
                _declaration(texts, module, name, where, line=line) for module, where, _, line in found]})
    finally:
        for index in (library, dependencies):
            if index is not None:
                index.__exit__()
    return finding


def judge_compiled(blobs, names: dict[str, Any], base_entries: list[dict[str, str]],
                   final_entries: list[dict[str, str]], root: Path | None) -> dict[str, Any]:
    """The duplicates the batch brings among the clashes the Lean service read from the compiled
    final tree (`names`, name_index.record_names): each one unless the same modules, or more,
    already clashed on that name at the batch's base. Without an index of the base, a clash is
    the batch's when one of its modules is a file the batch adds or changes. `elsewhere` counts
    the others, for the operator."""
    base, final = _lean_files(base_entries), _lean_files(final_entries)
    changed = {module_name(path) for path, sha in final.items() if base.get(path) != sha}
    project = {module_name(path) for path in final}
    library = open_index(tree_path(root, tree_key(base))) if root is not None else None
    texts = _Texts(blobs, final)
    finding: dict[str, Any] = {"stage": "after_build", "duplicates": [],
                               "library_index": "read" if library is not None else "none recorded for this Library"}
    elsewhere = 0
    try:
        for clash in names.get("clashes", []):
            modules = set(clash["modules"])
            if library is not None:
                before = library.clash(clash["name"])
                existing = before is not None and modules <= set(before)
            else:
                existing = not modules & changed
            if existing:
                elsewhere += 1
                continue
            entry: dict[str, Any] = {"name": clash["name"], "declarations": [
                _declaration(texts, module, clash["name"],
                             "batch" if module in changed else "library" if module in project else "dependency")
                for module in sorted(modules)]}
            if clash.get("derived"):
                entry["derived"] = clash["derived"]
            finding["duplicates"].append(entry)
    finally:
        if library is not None:
            library.__exit__()
    finding["elsewhere"] = elsewhere
    return finding


def _place(declaration: dict[str, Any]) -> str:
    text = declaration.get("path") or declaration["module"]
    if "line" in declaration:
        text += f" line {declaration['line']}"
    notes = [WHERE[declaration["where"]]]
    if declaration.get("unnamed_instances"):
        lines = declaration["unnamed_instances"]
        notes.append("its instance" + ("s" if len(lines) > 1 else "") + " without a name at line"
                     + ("s " if len(lines) > 1 else " ") + ", ".join(str(line) for line in lines[:12])
                     + (", …" if len(lines) > 12 else ""))
    return f"{text} ({'; '.join(notes)})"


def reason(finding: dict[str, Any]) -> str:
    """What the Integrator is told about the duplicates of `finding`."""
    duplicates = finding["duplicates"]
    count = f"{len(duplicates)} name" + ("s" if len(duplicates) != 1 else "")
    lines = [(BEFORE_LEAN if finding["stage"] == "before_lean" else AFTER_BUILD).format(count=count), EXPLANATION]
    if any(all(item["where"] != "batch" for item in duplicate["declarations"]) for duplicate in duplicates):
        lines.append(RENAMED)
    for duplicate in duplicates[:LISTED]:
        line = f"- `{duplicate['name']}`: " + "; ".join(_place(item) for item in duplicate["declarations"])
        if duplicate.get("derived"):
            line += f"; with {duplicate['derived']} name" + ("s" if duplicate["derived"] != 1 else "") \
                + " Lean derives from it (constructors, projections, auxiliary definitions)"
        lines.append(line)
    if len(duplicates) > LISTED:
        lines.append(f"- and {len(duplicates) - LISTED} more, listed in details.duplicate_names.")
    return "\n".join(lines)
