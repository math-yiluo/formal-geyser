"""Compiled outputs taken from an earlier build of the same sources, in place of compiling them.

Compiling a large Library again on the machine that has just compiled it takes hours and tells
nothing new. An
operator who has such a build names its directory (`taskctl init --adopt-build`), and a Lake
build of this application then takes from it the outputs of every module that the earlier build
compiled from the same source:

- Before the build, `approve` reads the earlier build's own record of each module (the trace Lake
  keeps beside a module's outputs) and writes an approval for each module that may be taken: the
  record is of a compile, it says nothing of `sorry`, every file it names is there, the source the
  earlier build has for the module equals the source to build byte for byte, and every project
  module it imports is taken from the same build.
- The build runs from the stand-in toolchain (lean_service.permits.stand_in), whose `lean`
  (lean_gate.py) is told where the approvals are. For an approved module it puts the earlier
  outputs where Lake asked for them and compiles nothing; any other module it compiles. Lake
  computes every input hash itself and records the outputs under them, in the workspace and in
  its artifact cache, so later builds with the registered compiler find them up to date.
- After the build, `verify` compares, for each approved module, what Lake has just recorded with
  what the earlier build recorded: the compiler, the options, the arguments, the source, the
  outputs of the project modules it imports, and its own outputs. Both sides are Lake's own
  hashes. A difference means that outputs were taken which this build would not have produced,
  and the caller discards what the build wrote.

What is not carried over: what the compiler said when it compiled a module (a warning is not
repeated; a module whose record mentions `sorry` is compiled, so that it is said again), and
kernel replay, which reads the outputs taken as it reads any others. The earlier build must be
one that Lake completed: `lake build --no-build` in it says whether it is.
"""
from __future__ import annotations

import json
import shutil
import tomllib
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Sequence

from .paths import module_name

ADOPT = "FORMAL_GEYSER_ADOPT"  # The environment variable lean_gate.py reads: the approvals' directory.
LIBRARY = Path(".lake") / "build" / "lib" / "lean"
INTERMEDIATE = Path(".lake") / "build" / "ir"
OLEAN_PARTS = ("olean", "olean.server", "olean.private")
# Beside a module's .olean, under its name; its C file is in the build's `ir` directory.
PARTS = (*OLEAN_PARTS, "ilean", "ir", "ir.sig")
# The outputs a trace of Lake 4.35 names, and the file each is: any other key is not known here.
_OUTPUTS = {"i": "ilean", "c": "c", "r": "ir", "rs": "ir.sig"}
_IMPORTED = ("importArts", "importAllArts")
_UNKNOWN = "the earlier build has no record of it"


@dataclass
class Adoption:
    """What `approve` decided: where the approvals are, and the earlier build's record of each
    approved module, by the module's source path."""
    approvals: Path
    projects: list[str]
    modules: frozenset[str]
    records: dict[str, dict] = field(default_factory=dict)
    refused: dict[str, int] = field(default_factory=dict)

    def summary(self) -> dict[str, Any]:
        return {"projects": self.projects, "modules": len(self.modules), "approved": len(self.records),
                "refused": dict(sorted(self.refused.items()))}


def check_projects(projects: Iterable[Path]) -> list[Path]:
    """The directories of earlier builds, resolved; each must hold a Lake build."""
    found = []
    for project in projects:
        project = Path(project).expanduser().resolve()
        if not (project / LIBRARY).is_dir():
            raise ValueError(f"{project} holds no Lake build to take compiled outputs from: it has no {LIBRARY.as_posix()}")
        found.append(project)
    return found


def _source_directories(project: Path) -> list[Path]:
    """Where a project keeps its Lean sources: the directories its lakefile.toml names, itself, and
    `source` (as the workspaces of this application have it)."""
    names: list[str] = []
    try:
        config = tomllib.loads((project / "lakefile.toml").read_text(encoding="utf-8"))
        configured = config.get("srcDir")
        base = configured if isinstance(configured, str) else "."
        names.append(base)
        libraries = config.get("lean_lib")
        for library in libraries if isinstance(libraries, list) else []:
            inner = library.get("srcDir") if isinstance(library, dict) else None
            if isinstance(inner, str):
                names.append(base + "/" + inner)
    except (OSError, ValueError):
        pass
    found: list[Path] = []
    for name in (*names, ".", "source"):
        directory = (project / name).resolve()
        if directory.is_dir() and directory not in found and (directory == project or project in directory.parents):
            found.append(directory)
    return found


def _leaves(items: Any, found: list[tuple[str, str]]) -> None:
    for item in items:
        caption, value = item
        if not isinstance(caption, str):
            raise ValueError("A trace input has no caption")
        if isinstance(value, list):
            _leaves(value, found)
        elif isinstance(value, str):
            found.append((caption, value))
        else:
            raise ValueError("A trace input is neither a hash nor a list")


def record(trace: Any, relative: str, modules: Iterable[str]) -> dict | None:
    """What a trace of Lake says its module was compiled from and into, in a form by which two
    builds of the module are compared; None if the trace is not of the shape Lake 4.35 writes.

    Left out, because they differ between two builds that agree: the names of the package and its
    library, the path of the source, `--json` among the arguments (it changes how messages are
    printed), and the hashes that cover what an import imports in turn, which count the modules of
    a library only where that library is a package of the workspace."""
    modules = modules if isinstance(modules, (set, frozenset)) else set(modules)
    try:
        found: list[tuple[str, str]] = []
        _leaves(trace["inputs"], found)
        outputs = trace["outputs"]
    except (KeyError, TypeError, ValueError):
        return None
    if not isinstance(outputs, dict):
        return None
    compiler = [(caption, value) for caption, value in found if caption.startswith("Lean ")]
    options = [value for caption, value in found if caption == "options"]
    kind = [caption for caption, _ in found if caption.startswith("isModule: ")]
    arguments = [caption for caption, _ in found if caption.startswith("Module.leanArgs: ")]
    source = [value for caption, value in found if caption.replace("\\", "/").endswith("/" + relative)]
    if any(len(item) != 1 for item in (compiler, options, kind, arguments, source)):
        return None
    imports = {}
    for caption, value in found:
        name, _, facet = caption.rpartition(":")
        if facet in _IMPORTED and name in modules:
            imports[caption] = value
    listed = arguments[0][len("Module.leanArgs: "):].strip()
    given = [item for item in listed.removeprefix("#[").removesuffix("]").split(", ") if item and item != "--json"]
    return {"compiler": list(compiler[0]), "options": options[0], "kind": kind[0], "arguments": given,
            "source": source[0], "imports": imports, "outputs": outputs}


def _expected(outputs: dict) -> set[str] | None:
    """The files a trace's outputs name, or None if it names one that is not known here."""
    oleans = outputs.get("o")
    if not isinstance(oleans, list) or not 1 <= len(oleans) <= len(OLEAN_PARTS):
        return None
    if any(key not in ("o", "m", *_OUTPUTS) for key in outputs):
        return None
    return {*OLEAN_PARTS[:len(oleans)], *(part for key, part in _OUTPUTS.items() if outputs.get(key) is not None)}


def approve(projects: Sequence[Path], sources: dict[str, bytes], approvals: Path) -> Adoption:
    """Decide, for each Lean source of `sources` (by relative path), whether its compiled outputs
    may be taken from one of `projects`, the first that qualifies, and write an approval for each
    that may into `approvals`, which is made anew: `<module path without .lean>.json`, naming where
    the earlier build has each output. It walks every module: run it in a thread."""
    from .mathematical_artifacts import module_imports

    if approvals.exists():
        shutil.rmtree(approvals)
    approvals.mkdir(parents=True)
    paths = {module_name(relative): relative for relative in sources if relative.endswith(".lean")}
    names = frozenset(paths)
    places = [(project, _source_directories(project)) for project in projects]
    adoption = Adoption(approvals, [str(project) for project in projects], names)
    chosen: dict[str, int | None] = {}
    refused: Counter[str] = Counter()
    imports: dict[str, list[str] | None] = {}

    def imported(module: str) -> list[str] | None:
        if module not in imports:
            try:
                found = module_imports(sources[paths[module]].decode("utf-8-sig"))
                imports[module] = sorted((found & names) - {module})
            except (ValueError, UnicodeDecodeError):
                imports[module] = None
        return imports[module]

    def candidate(module: str, index: int) -> tuple[dict[str, str], dict] | str:
        project, directories = places[index]
        relative = paths[module]
        parts = relative[:-len(".lean")].split("/")
        base = (project / LIBRARY).joinpath(*parts)
        try:
            trace = json.loads(base.with_name(base.name + ".trace").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return _UNKNOWN
        if not isinstance(trace, dict) or trace.get("synthetic") is not False or not isinstance(trace.get("log"), list):
            return "its record is not of a compile"
        for entry in trace["log"]:
            if not isinstance(entry, dict):
                return "its record is not of a compile"
            if entry.get("level") != "trace" and "sorry" in str(entry.get("message", "")):
                return "the compiler spoke of sorry"
        found = record(trace, relative, names)
        expected = _expected(found["outputs"]) if found is not None else None
        if found is None or expected is None:
            return "its record has another shape"
        files = {part: str(path) for part in PARTS if (path := base.with_name(f"{base.name}.{part}")).is_file()}
        intermediate = (project / INTERMEDIATE).joinpath(*parts)
        intermediate = intermediate.with_name(intermediate.name + ".c")
        if intermediate.is_file():
            files["c"] = str(intermediate)
        if set(files) != expected or not {"olean", "ilean", "c"} <= expected:
            return "not all of its outputs are there"
        body = None
        for directory in directories:
            path = directory.joinpath(*relative.split("/"))
            try:
                if path.is_file():
                    body = path.read_bytes()
                    break
            except OSError:
                continue
        if body is None:
            return "the earlier build has no source for it"
        if body != sources[relative]:
            return "its source differs"
        if any(chosen.get(needed) != index for needed in imported(module) or []):
            return "a module it imports is not taken from the same build"
        return files, found

    def decide(module: str) -> None:
        if imported(module) is None:
            chosen[module] = None
            refused["its imports could not be read"] += 1
            return
        reasons = []
        for index in range(len(places)):
            result = candidate(module, index)
            if isinstance(result, str):
                reasons.append(result)
                continue
            files, found = result
            target = approvals.joinpath(*paths[module][:-len(".lean")].split("/"))
            target.parent.mkdir(parents=True, exist_ok=True)
            target.with_name(target.name + ".json").write_text(json.dumps({"files": files}), encoding="utf-8")
            chosen[module] = index
            adoption.records[paths[module]] = found
            return
        chosen[module] = None
        # Of several builds, what kept it from the one that has it.
        refused[next((reason for reason in reasons if reason != _UNKNOWN), _UNKNOWN)] += 1

    # Each module after the project modules it imports; a module on an import cycle is compiled.
    active: set[str] = set()
    for start in sorted(paths):
        stack = [(start, False)]
        while stack:
            module, returning = stack.pop()
            if module in chosen:
                continue
            if returning:
                active.discard(module)
                decide(module)
                continue
            if module in active:
                continue
            needed = imported(module)
            pending = [item for item in needed or [] if item not in chosen and item not in active]
            if not pending:
                decide(module)
                continue
            active.add(module)
            stack.append((module, True))
            stack.extend((item, False) for item in pending)
    adoption.refused = dict(refused)
    return adoption


def verify(adoption: Adoption, library: Path) -> list[str]:
    """The approved modules whose record in `library`, the build's own output directory, differs
    from the earlier build's, by source path. A module the build did not reach has no record
    there and is passed over. It reads every record: run it in a thread."""
    differing = []
    for relative, earlier in adoption.records.items():
        base = library.joinpath(*relative[:-len(".lean")].split("/"))
        path = base.with_name(base.name + ".trace")
        try:
            trace = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            continue
        except (OSError, ValueError):
            differing.append(relative)
            continue
        if record(trace, relative, adoption.modules) != earlier:
            differing.append(relative)
    return sorted(differing)
