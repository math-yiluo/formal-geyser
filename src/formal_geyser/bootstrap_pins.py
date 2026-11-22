"""The Lean/Mathlib baselines an instance may be initialized on, and the lock of one instance.

A baseline is a Lean release with the Mathlib commit of the same release tag. An instance is
initialized on one baseline and keeps it: its pins are recorded in its initialization record and
in the Library's `lean-environment.lock.json`, and every later check reads them from there.
Moving an instance to another baseline is a migration of its Library into a new instance,
never a change in place.

Besides the baseline, a lock may pin packages: other Lean libraries at exact commits, of which
the import closure of the named root modules is compiled once at preparation, against the
baseline's Mathlib, and registered with the environment as one more prebuilt library each. Their
Lake configuration is never loaded; the options they are compiled with are part of the pin.
A package is fetched from its repository, or it is vendored: its files are kept with the Library
(PackagePin), and the instance needs no other repository than Mathlib's.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any

MATHLIB_REPOSITORY = "https://github.com/leanprover-community/mathlib4.git"
LOCK_NAME = "lean-environment.lock.json"
_SHA = re.compile(r"[0-9a-f]{40}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}\Z")
_MODULE = re.compile(r"[A-Za-z_][A-Za-z0-9_']*(?:\.[A-Za-z_][A-Za-z0-9_']*)*\Z")
_OPTION = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*\Z")
_REPOSITORY = re.compile(r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
_DIRECTORY = re.compile(r"(?:[A-Za-z0-9_][A-Za-z0-9_.-]*(?:/[A-Za-z0-9_][A-Za-z0-9_.-]*)*)?\Z")
MAX_PACKAGES = 16
MAX_ROOTS = 2000
PACKAGE_KEYS = ("name", "repository", "commit", "roots", "source_directory", "lean_options", "source_sha256",
                "vendored")
# Where vendored packages are kept, one directory each by the package's name: beside the sources of
# an initial Library, in the library of a core bundle and in the public repository. The instance's
# own repository keeps each on a branch of that name, `external/<name>`, outside the Library's tree.
EXTERNAL_DIRECTORY = "external"
OptionValue = bool | int | str
Options = tuple[tuple[str, OptionValue], ...]


@dataclass(frozen=True)
class Baseline:
    """One Lean release and the Mathlib commit of its release tag."""
    lean_version: str
    lean_commit: str
    mathlib_commit: str
    mathlib_tag: str
    mathlib_repository: str = MATHLIB_REPOSITORY

    @property
    def lean_toolchain(self) -> str:
        return f"leanprover/lean4:v{self.lean_version}"

    @property
    def cache_key(self) -> str:
        return f"lean-{self.lean_commit[:12]}-mathlib-{self.mathlib_commit[:12]}"

    def pins(self) -> dict[str, str]:
        return {"lean_toolchain": self.lean_toolchain, "lean_commit": self.lean_commit,
                "mathlib_repository": self.mathlib_repository, "mathlib_commit": self.mathlib_commit}


# The first is the one a new instance gets when nothing names another.
BASELINES = (
    Baseline("4.34.0", "293d5d0c0c3f3dded4688b3ccd6a33939ac5102b",
             "5ed2965256430c3649e86755f9576b54eca72435", "v4.34.0"),
    Baseline("4.35.0", "eb6cafb7290e8bd5f2937522d8d804f58f02bafc",
             "56a005855ea17e0b0958f73ec801ae140b0a1679", "v4.35.0"),
)
DEFAULT_BASELINE = BASELINES[0]

# The default baseline under its former names.
LEAN_VERSION = DEFAULT_BASELINE.lean_version
LEAN_TOOLCHAIN = DEFAULT_BASELINE.lean_toolchain
LEAN_COMMIT = DEFAULT_BASELINE.lean_commit
MATHLIB_COMMIT = DEFAULT_BASELINE.mathlib_commit
MATHLIB_TAG = DEFAULT_BASELINE.mathlib_tag
CACHE_KEY = DEFAULT_BASELINE.cache_key


def pinned_versions() -> dict[str, str]:
    """The pins of the default baseline."""
    return DEFAULT_BASELINE.pins()


def supported() -> str:
    return ", ".join(item.lean_version for item in BASELINES)


def baseline_for(pins: Any) -> Baseline:
    """The supported baseline with exactly these pins."""
    for item in BASELINES:
        if pins == item.pins():
            return item
    raise ValueError("These Lean/Mathlib pins are not a supported baseline (supported: Lean " + supported() + ")")


def baseline_named(version: str) -> Baseline:
    """The supported baseline of a Lean version: `4.35.0`, `v4.35.0` or the toolchain name."""
    wanted = version.strip().removeprefix("leanprover/lean4:").removeprefix("v")
    for item in BASELINES:
        if wanted == item.lean_version:
            return item
    raise ValueError(f"Lean {version!r} is not a supported baseline (supported: Lean " + supported() + ")")


@dataclass(frozen=True)
class PackagePin:
    """One pinned package: where its source is, which of it is compiled, and how.

    `roots` are the modules the Library may import; their import closure inside the package is
    what is compiled. `source_directory` is where the package's modules start in its repository
    (empty for the top). `lean_options` are the options the package is compiled with; None reads
    them from the `[leanOptions]` table of the package's `lakefile.toml`. `source_sha256` binds
    the bytes of the compiled closure and those options; preparation computes it and refuses a
    lock that names another, or none.

    A `vendored` package is not fetched. The closure of its roots is kept with the Library, byte
    for byte as at `commit` of `repository`, which then only say where it was copied from: beside
    the Library's sources in `external/<name>/`, and in the instance's repository on the branch of
    that name. Its lock entry names `lean_options` and `source_sha256`, since there is no
    `lakefile.toml` to read and nothing but the hash to check the files against.
    """
    name: str
    repository: str
    commit: str
    roots: tuple[str, ...]
    source_directory: str = ""
    lean_options: Options | None = None
    source_sha256: str | None = None
    vendored: bool = False

    def document(self) -> dict[str, Any]:
        value: dict[str, Any] = {"name": self.name, "repository": self.repository, "commit": self.commit,
                                 "roots": list(self.roots)}
        if self.source_directory:
            value["source_directory"] = self.source_directory
        if self.lean_options is not None:
            value["lean_options"] = dict(self.lean_options)
        if self.source_sha256 is not None:
            value["source_sha256"] = self.source_sha256
        if self.vendored:
            value["vendored"] = True
        return value


def lean_options(value: Any) -> Options:
    """Lean options as sorted pairs, from a table of dotted names; nested tables join their names,
    as Lake reads `[leanOptions]`."""
    found: dict[str, OptionValue] = {}

    def walk(prefix: str, table: Any) -> None:
        if not isinstance(table, dict) or len(table) > 200:
            raise ValueError("Lean options must be a table of names and values")
        for key, item in table.items():
            name = f"{prefix}.{key}" if prefix else key
            if not isinstance(key, str) or _OPTION.fullmatch(name) is None:
                raise ValueError(f"Not a Lean option name: {name!r}")
            if isinstance(item, dict):
                walk(name, item)
            elif isinstance(item, (bool, int)) or (isinstance(item, str) and len(item) <= 200 and item.isprintable()):
                found[name] = item
            else:
                raise ValueError(f"Lean option {name} must be a boolean, an integer or a short string")
    walk("", value)
    return tuple(sorted(found.items()))


def package_pin(value: Any) -> PackagePin:
    if not isinstance(value, dict) or set(value) - set(PACKAGE_KEYS):
        raise ValueError("A package pin has name, repository, commit, roots and, optionally, source_directory, "
                         "lean_options, source_sha256 and vendored")
    name, repository, commit, roots = (value.get(key) for key in ("name", "repository", "commit", "roots"))
    if not isinstance(name, str) or _NAME.fullmatch(name) is None:
        raise ValueError("A package name is letters, digits, hyphens and underscores, starting with a letter")
    if not isinstance(repository, str) or _REPOSITORY.fullmatch(repository.removesuffix(".git")) is None:
        raise ValueError(f"Package {name}: the repository must be https://github.com/OWNER/NAME")
    if not isinstance(commit, str) or _SHA.fullmatch(commit) is None:
        raise ValueError(f"Package {name}: the commit must be a full 40-digit commit hash, not a branch or tag")
    if (not isinstance(roots, list) or not roots or len(roots) > MAX_ROOTS or len(set(roots)) != len(roots)
            or not all(isinstance(root, str) and len(root) <= 240 and _MODULE.fullmatch(root) for root in roots)):
        raise ValueError(f"Package {name}: roots must be a nonempty list of distinct module names")
    directory = value.get("source_directory", "")
    if (not isinstance(directory, str) or len(directory) > 200 or _DIRECTORY.fullmatch(directory) is None
            or ".." in directory.split("/")):
        raise ValueError(f"Package {name}: source_directory must be a relative directory of the repository")
    options = value.get("lean_options")
    sha = value.get("source_sha256")
    if sha is not None and (not isinstance(sha, str) or _DIGEST.fullmatch(sha) is None):
        raise ValueError(f"Package {name}: source_sha256 must be 64 hexadecimal digits")
    vendored = value.get("vendored", False)
    if type(vendored) is not bool:
        raise ValueError(f"Package {name}: vendored must be true or false")
    if vendored and (options is None or sha is None):
        raise ValueError(f"Package {name}: a vendored package names its lean_options and its source_sha256")
    return PackagePin(name=name, repository=repository.removesuffix(".git"), commit=commit, roots=tuple(roots),
                      source_directory=directory, lean_options=None if options is None else lean_options(options),
                      source_sha256=sha, vendored=vendored)


def package_pins(value: Any) -> tuple[PackagePin, ...]:
    if value is None:
        return ()
    if not isinstance(value, list) or len(value) > MAX_PACKAGES:
        raise ValueError(f"packages must be a list of at most {MAX_PACKAGES} package pins")
    pins = tuple(package_pin(item) for item in value)
    names = [pin.name.casefold() for pin in pins]
    if len(set(names)) != len(names) or "mathlib" in names:
        raise ValueError("Package names must be distinct, and none may be mathlib")
    return pins


def parse_lock(value: Any) -> tuple[Baseline, tuple[PackagePin, ...]]:
    """A lock document: the four pins of a supported baseline and, optionally, `packages`."""
    if not isinstance(value, dict):
        raise ValueError("The Lean environment lock must be a JSON object")
    pins = {key: item for key, item in value.items() if key != "packages"}
    return baseline_for(pins), package_pins(value.get("packages"))


def lock_document(baseline: Baseline, packages: tuple[PackagePin, ...] = ()) -> dict[str, Any]:
    """What `lean-environment.lock.json` holds; without packages, exactly the four pins."""
    value: dict[str, Any] = dict(baseline.pins())
    if packages:
        value["packages"] = [pin.document() for pin in packages]
    return value


def lock_bytes(baseline: Baseline, packages: tuple[PackagePin, ...] = ()) -> bytes:
    return (json.dumps(lock_document(baseline, packages), indent=2) + "\n").encode()


def closure_sha256(files: dict[str, bytes], options: Options) -> str:
    """The content hash of a package's compiled closure: its source files by path, and its options."""
    listing = [[path, hashlib.sha256(files[path]).hexdigest()] for path in sorted(files)]
    body = json.dumps({"files": listing, "lean_options": [list(item) for item in options]},
                      ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()
