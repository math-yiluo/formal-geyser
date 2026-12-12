"""The `lakefile.toml` that Git sync puts at the top of the public tree of a Lean project.

The instance never reads it: its own builds lay the Library out themselves (lake_build) and take
Mathlib and the pinned packages prebuilt. It is for a reader of the public repository, who can
then build what the repository holds with Lake and nothing else of this application:

- the Library, one library for each top-level directory or root file that holds Lean modules;
- each vendored package, published beside the Library in `external/<name>/`, as libraries of the
  same Lake package with the Lean options of its pin (the package has no Lake configuration of
  its own there: only its modules and its license files are kept): one library for each
  top-level name of its directory that holds modules, since the closure of its roots may reach
  a module under another name than the roots have;
- each fetched package, as a requirement on its repository at the pinned commit;
- Mathlib, as a requirement at the commit of the instance's baseline. Mathlib's own manifest
  pins what Mathlib requires.

The Lean toolchain is in `lean-toolchain`, which the Library holds. The file is made again for
every publication, from the reviewed source of that publication and the instance's recorded
environment, so a new top-level directory of the Library is declared when it is published.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Callable, Iterable

from ..bootstrap_pins import EXTERNAL_DIRECTORY, PackagePin, baseline_for, package_pins

NAME = "lakefile.toml"
# A module name component that needs no quoting as a Lean name in Lake's configuration.
_COMPONENT = re.compile(r"[A-Za-z_][A-Za-z0-9_']*\Z")
_BARE_KEY = re.compile(r"[A-Za-z0-9_-]+\Z")
_PACKAGE_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}\Z")

Generator = Callable[[Iterable[str], dict[str, list[str]]], dict[str, bytes]]


def _string(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def _strings(values: Iterable[str]) -> str:
    return "[" + ", ".join(_string(value) for value in values) + "]"


def _option(name: str, value: Any) -> str:
    key = ".".join(part if _BARE_KEY.fullmatch(part) else _string(part) for part in name.split("."))
    text = ("true" if value else "false") if isinstance(value, bool) else (
        str(value) if isinstance(value, int) else _string(str(value)))
    return f"{key} = {text}"


def library_roots(paths: Iterable[str]) -> tuple[dict[str, list[str]], list[str]]:
    """The libraries of a source tree, by its top-level names that hold Lean modules: for each, the
    module globs Lake builds (`N` for a root file `N.lean`, `N.+` for the modules below `N/`);
    and the top-level names that are no Lean name, whose modules are not declared."""
    below: set[str] = set()
    files: set[str] = set()
    for path in paths:
        if not path.endswith(".lean"):
            continue
        top, _, rest = path.partition("/")
        if rest:
            below.add(top)
        else:
            files.add(top[:-5])
    declared: dict[str, list[str]] = {}
    left: list[str] = []
    for name in sorted(below | files):
        if _COMPONENT.fullmatch(name) is None:
            left.append(name)
            continue
        declared[name] = [*([name] if name in files else []), *([name + ".+"] if name in below else [])]
    return declared, left


def _package_libraries(pin: PackagePin, entries: Iterable[str]) -> dict[str, tuple[str, list[str]]]:
    """The libraries of a vendored package: for each, `globs` or `roots` and the module names.

    By what its published directory holds at its top (a directory `N/` gives the modules `N.+`, a
    file `N.lean` the module `N`): the closure of a pin's roots may reach modules under another
    top-level name than the roots have, and Lake finds a module only in a library that claims
    its name. With nothing known of the directory, by the pin's roots.
    """
    found, _ = library_roots((entry + "x.lean") if entry.endswith("/") else entry for entry in entries)
    if found:
        return {top: ("globs", globs) for top, globs in found.items()}
    by_top: dict[str, list[str]] = {}
    for root in pin.roots:
        by_top.setdefault(root.split(".", 1)[0], []).append(root)
    return {top: ("roots", roots) for top, roots in sorted(by_top.items())}


def lakefile(paths: Iterable[str], published: dict[str, list[str]] | Iterable[str], pins: dict[str, str],
             packages: tuple[PackagePin, ...], name: str) -> bytes | None:
    """The file for a reviewed source with these paths, published with these vendored packages
    beside it (each by its name, with the entries at the top of its directory, a directory's name
    ending in `/`); None when the source holds no Lean module."""
    declared, left = library_roots(paths)
    if not declared:
        return None
    beside = dict(published) if isinstance(published, dict) else {item: [] for item in published}
    package = name if _PACKAGE_NAME.fullmatch(name or "") else "Library"
    lines = [
        "# Written by FormalGeyser with each publication, for readers of this repository. With the Lean",
        "# toolchain named in `lean-toolchain`, `lake build` compiles the Library against the Mathlib",
        "# commit below. The instance that maintains the repository does not read this file.",
        f"name = {_string(package)}",
        f"defaultTargets = {_strings(declared)}",
        "",
        "[[require]]",
        'name = "mathlib"',
        f"git = {_string(pins['mathlib_repository'])}",
        f"rev = {_string(pins['mathlib_commit'])}",
    ]
    for pin in packages:
        if not pin.vendored:
            lines += ["", f"# {pin.name}, at the commit this Library is compiled against.", "[[require]]",
                      f"name = {_string(pin.name)}", f"git = {_string(pin.repository)}", f"rev = {_string(pin.commit)}"]
    if left:
        lines += ["", "# Not declared, their top-level names being no Lean names: " + ", ".join(left) + "."]
    for library, globs in declared.items():
        lines += ["", "[[lean_lib]]", f"name = {_string(library)}", f"globs = {_strings(globs)}"]
    for pin in packages:
        if not pin.vendored:
            continue
        if pin.name not in beside:
            lines += ["", f"# The package {pin.name} is not published with this tree."]
            continue
        libraries = _package_libraries(pin, beside[pin.name])
        lines += ["",
                  f"# {pin.name}, kept unchanged in {EXTERNAL_DIRECTORY}/{pin.name}/ from {pin.repository}",
                  f"# at commit {pin.commit}, with the Lean options it is compiled with. Not a default",
                  f"# target: `lake build {' '.join(libraries)}` builds it."]
        for index, (top, (field, modules)) in enumerate(libraries.items()):
            lines += [*([""] if index else []), "[[lean_lib]]", f"name = {_string(top)}",
                      f"srcDir = {_string(EXTERNAL_DIRECTORY + '/' + pin.name)}", f"{field} = {_strings(modules)}"]
            if pin.lean_options:
                lines += ["", "[lean_lib.leanOptions]", *(_option(key, value) for key, value in pin.lean_options)]
    return ("\n".join(lines) + "\n").encode("utf-8")


def generator(state_dir: Path, name: str) -> Generator | None:
    """What makes the public tree's generated top-level files for the instance in `state_dir`, from
    the paths of a reviewed source and the vendored packages published with it (each with the
    entries at the top of its directory); None for an instance with no recorded Lean environment."""
    try:
        record = json.loads((Path(state_dir) / "initialization.json").read_text(encoding="utf-8"))
        pins = baseline_for(record.get("pins")).pins()
        packages = package_pins(record.get("packages"))
    except (OSError, ValueError, AttributeError):
        return None

    def generated(paths: Iterable[str], published: dict[str, list[str]]) -> dict[str, bytes]:
        body = lakefile(paths, published, pins, packages, name)
        return {} if body is None else {NAME: body}
    return generated
