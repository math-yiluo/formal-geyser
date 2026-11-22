from __future__ import annotations

import re
import unicodedata
from pathlib import Path, PurePosixPath

# The characters of an identifier as Lean 4.34 reads one (Init/Meta/Defs.lean: isLetterLike,
# isSubScriptAlnum, isIdFirst, isIdRest); Char.isAlpha and Char.isDigit there are ASCII only.
_LETTER_LIKE = ("\u03b1-\u03ba\u03bc-\u03c9"               # Lower Greek but λ
                "\u0391-\u039f\u03a1\u03a2\u03a4-\u03a9"   # Upper Greek but Π and Σ
                "\u03ca-\u03fb"                            # Coptic
                "\u1f00-\u1ffe"                            # Polytonic Greek
                "\u2100-\u214f"                            # Letterlike Symbols
                "\U0001d49c-\U0001d59f"                    # Script, double-struck and Fraktur
                "\u00c0-\u00d6\u00d8-\u00f6\u00f8-\u00ff"  # Latin-1 letters but × and ÷
                "\u0100-\u017f")                           # Latin Extended-A
_SUBSCRIPT = "\u2080-\u2089\u2090-\u209c\u1d62-\u1d6a\u2c7c"  # isSubScriptAlnum
_ID_FIRST = "A-Za-z_" + _LETTER_LIKE
_ID_REST = _ID_FIRST + "0-9'!?" + _SUBSCRIPT
_COMPONENT = f"[{_ID_FIRST}][{_ID_REST}]*"
_NAME = re.compile(rf"{_COMPONENT}(?:\.{_COMPONENT})*")
_NAME_CHARACTER = re.compile(f"[{_ID_REST}.]")
_MODULE = re.compile(r"[A-Za-z_][A-Za-z0-9_']*(?:\.[A-Za-z_][A-Za-z0-9_']*)*\Z")
_HASH = re.compile(r"[0-9a-f]{64}\Z")
_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
             *(f"LPT{i}" for i in range(1, 10))}


def lean_name(value: str) -> str:
    """A declaration's qualified name: identifiers joined by dots, each as Lean reads it without
    «» escapes, such as `MaximalIdealPowSuccQuot.inductionOn₂` or `α_mul'`. Lean's String.toName
    reads exactly these components back, and Name.toString writes them unchanged, as the
    inspector's report must. No whitespace, control character, quote, backslash or escape can
    be part of one. Names go into JSON and process arguments, never into Lean source."""
    if len(value) > 240:
        raise ValueError("A Lean name has at most 240 characters")
    if not _NAME.fullmatch(value):
        detail = ""
        foreign = next((character for character in value if not _NAME_CHARACTER.fullmatch(character)), None)
        if foreign is not None:
            # Named in ASCII, never echoed: it may be a control character.
            label = f"U+{ord(foreign):04X} {unicodedata.name(foreign, '')}".rstrip()
            detail = f"; {label} is not a Lean identifier character"
        raise ValueError("Expected a qualified Lean name: identifiers joined by dots, written without «» escapes"
                         + detail)
    return value


def lean_module_name(value: str) -> str:
    """A module's name, which names its source file (module_path): a deliberately portable ASCII
    subset of Lean names, never source interpolation."""
    if len(value) > 240 or not _MODULE.fullmatch(value):
        raise ValueError("Expected an ASCII qualified Lean module name")
    return value


def content_hash(value: str) -> str:
    if not _HASH.fullmatch(value):
        raise ValueError("Expected a lowercase SHA-256 digest")
    return value


def relative_path(value: str) -> str:
    if not value or len(value) > 240 or "\\" in value or ":" in value or "\x00" in value:
        raise ValueError("Expected a portable relative POSIX path")
    parts = value.split("/")
    if any(not part or part in {".", ".."} or part.endswith((".", " ")) for part in parts):
        raise ValueError("Path has an empty, traversal, or ambiguous component")
    if any(part.split(".")[0].upper() in _RESERVED for part in parts):
        raise ValueError("Windows device names are not valid artifact paths")
    if any(any(ord(ch) < 32 or ch in '<>"|?*' for ch in part) for part in parts):
        raise ValueError("Path contains a nonportable character")
    if PurePosixPath(value).is_absolute():
        raise ValueError("Absolute artifact paths are not allowed")
    return value


def module_path(name: str) -> str:
    return lean_module_name(name).replace(".", "/") + ".lean"


def module_name(path: str) -> str:
    """The Lean module a source file defines: `A/B.lean` defines `A.B`."""
    return path.removesuffix(".lean").replace("/", ".")


def safe_child(root: Path, relative: str) -> Path:
    relative_path(relative)
    resolved_root = root.resolve()
    target = resolved_root.joinpath(*relative.split("/"))
    for parent in (target, *target.parents):
        if parent == resolved_root:
            break
        if parent.is_symlink():
            raise ValueError("Linked artifact paths are not allowed")
    if not target.resolve().is_relative_to(resolved_root):
        raise ValueError("Artifact path escapes its root")
    return target
