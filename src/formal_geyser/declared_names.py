"""The names a Lean source declares by name, as far as its text shows them.

Lean names some declarations itself while it elaborates them: an instance without a name gets
one from its elaborated type (`instFooBool`, `instFooBool_1` when that name is taken among its
imports), `deriving` and notation commands name what they add, and a structure or an inductive
type brings its constructors, projections and recursors. None of these can be read from the
text, so this reader leaves them out; the names of a compiled module are read from its compiled
output instead (lean_tools/ModuleNames.lean). What it reads, it reads as Lean 4.34 names it
(Lean/Elab/DeclModifiers.lean, mkDeclName and applyVisibility):

- a declaration's name is the current namespace followed by the name written, unless that name
  begins with `_root_`, which then stands for the root;
- `namespace A.B` opens one scope for each component, `section` one for each component of its
  name (one when it has none), `mutual` one; `end` closes one for each component of its name;
- a `private` declaration is renamed `_private.<module>.0.<name>`, which no other module can
  declare, and so is left out. In a `module` file every declaration is private except one marked
  `public` or inside a `public section` (and the scopes opened inside one);
- `protected`, `noncomputable`, `local`, `scoped`, attributes and doc comments change no name;
- comments, strings, characters and syntax quotations are not read for declarations.

Any other command declares nothing this reader reports. Where the text leaves a doubt (it ends
inside a comment, a string or a quotation; an `end` has no scope to close; a `namespace` has no
name) it reads no further. The aim is that a name it gives is a name Lean gives the declaration,
so that a check built on it reports no duplicate Lean would not see; what it cannot read, the
check of the compiled modules finds. `lemma`, `alias` and `irreducible_def` are read as the
Mathlib and Batteries commands they are wherever those are imported (an `alias` only with its
`:=`).
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from .paths import _ID_FIRST, _ID_REST

_COMPONENT = re.compile(f"[{_ID_FIRST}][{_ID_REST}]*")
_IDENTIFIER_START = re.compile(f"[{_ID_FIRST}«]")
_CHARACTER = re.compile(r"'(?:\\(?:u\{[0-9A-Fa-f]+\}|x[0-9A-Fa-f]{2}|.)|[^'\\\n])'")
_RAW_STRING = re.compile(r'r(#*)"')

# The declarations whose name the text gives, by their keyword. A theorem (`lemma` is Mathlib's
# spelling) is "theorem"; an instance may be a theorem too (an instance of a class of
# propositions is one), and an alias is what it names, so each of these is "maybe a theorem".
DECLARATIONS = {
    "def": "definition", "abbrev": "definition", "opaque": "definition", "axiom": "definition",
    "structure": "definition", "class": "definition", "inductive": "definition",
    "irreducible_def": "definition", "theorem": "theorem", "lemma": "theorem",
    "instance": "instance", "alias": "alias",
}
MODIFIERS = frozenset({"private", "protected", "public", "noncomputable", "unsafe", "partial", "nonrec",
                       "meta", "local", "scoped"})
# Words Lean reads as keywords where an identifier could stand: none of them is a name.
KEYWORDS = frozenset({
    *DECLARATIONS, *MODIFIERS, "namespace", "section", "end", "mutual", "where", "with", "deriving",
    "extends", "example", "variable", "universe", "open", "export", "attribute", "set_option", "in",
    "fun", "let", "have", "show", "from", "by", "do", "then", "else", "if", "match", "at", "import",
    "module", "prelude", "termination_by", "decreasing_by", "omit", "include", "notation", "macro",
    "syntax", "elab", "macro_rules", "elab_rules", "infix", "infixl", "infixr", "prefix", "postfix",
})


@dataclass(frozen=True)
class Declared:
    """One name a source declares: as Lean writes it (Name.toString), the line of the name
    (from 1), and the kind of declaration ("theorem", "definition", "instance", "alias")."""
    name: str
    line: int
    kind: str

    @property
    def maybe_theorem(self) -> bool:
        """Whether Lean may record it as a theorem, which another module may declare again with the
        same statement (Lean's import accepts the same theorem twice)."""
        return self.kind != "definition"


@dataclass(frozen=True)
class _Token:
    text: str
    line: int
    column: int
    identifier: tuple[str, ...] | None = None  # The components of an identifier.


def _component(text: str) -> str:
    """A name component as Name.toString writes it: escaped only when it is no identifier."""
    return text if _COMPONENT.fullmatch(text) else "«" + text + "»"


class _Unreadable(ValueError):
    """The text ends inside a comment, a string or a quotation."""


def _tokens(source: str, *, literals: bool = False) -> list[_Token]:
    """Identifiers (dotted, «» components unescaped where they need no escape) and single
    characters, with their positions; comments, strings, characters, name literals and syntax
    quotations are left out. With `literals`, each string, raw string, character, name literal
    and syntax quotation is kept as one token whose text is its source exactly as written (and
    which has no identifier); comments are left out either way."""
    tokens: list[_Token] = []
    size, index, line, line_start = len(source), 0, 1, 0

    def advance(end: int) -> None:
        nonlocal index, line, line_start
        breaks = source.count("\n", index, end)
        if breaks:
            line += breaks
            line_start = source.rfind("\n", index, end) + 1
        index = end

    def literal(end: int) -> None:
        if literals:
            tokens.append(_Token(source[index:end], line, index - line_start))
        advance(end)

    def skip_comment(start: int) -> int:
        depth, position = 1, start + 2
        while position < size and depth:
            if source.startswith("/-", position):
                depth, position = depth + 1, position + 2
            elif source.startswith("-/", position):
                depth, position = depth - 1, position + 2
            else:
                position += 1
        if depth:
            raise _Unreadable("an unterminated comment")
        return position

    def skip_string(start: int) -> int:
        position = start + 1
        while position < size and source[position] != '"':
            position += 2 if source[position] == "\\" else 1
        if position >= size:
            raise _Unreadable("an unterminated string")
        return position + 1

    def skip_quotation(start: int) -> int:
        """From the `(` of a syntax quotation to past its matching `)`."""
        depth, position = 0, start
        while position < size:
            character = source[position]
            if source.startswith("--", position):
                end = source.find("\n", position)
                position = size if end < 0 else end
                continue
            if source.startswith("/-", position):
                position = skip_comment(position)
                continue
            if character == '"':
                position = skip_string(position)
                continue
            if character == "(":
                depth += 1
            elif character == ")":
                depth -= 1
                if depth == 0:
                    return position + 1
            position += 1
        raise _Unreadable("an unterminated syntax quotation")

    def identifier(start: int) -> tuple[tuple[str, ...], int]:
        parts, position = [], start
        while True:
            if source[position] == "«":
                end = source.find("»", position + 1)
                if end < 0:
                    raise _Unreadable("an unterminated «» identifier")
                parts.append(_component(source[position + 1:end]))
                position = end + 1
            else:
                match = _COMPONENT.match(source, position)
                assert match is not None
                parts.append(match.group())
                position = match.end()
            if (position + 1 < size and source[position] == "."
                    and _IDENTIFIER_START.match(source, position + 1)):
                position += 1
                continue
            return tuple(parts), position

    while index < size:
        character = source[index]
        if character in " \t\r\n﻿":
            advance(index + 1)
        elif source.startswith("--", index):
            end = source.find("\n", index)
            advance(size if end < 0 else end)
        elif source.startswith("/-", index):
            advance(skip_comment(index))
        elif (raw := _RAW_STRING.match(source, index)) and not (index and _COMPONENT.match(source[index - 1])):
            closing = '"' + raw.group(1)
            end = source.find(closing, raw.end())
            if end < 0:
                raise _Unreadable("an unterminated raw string")
            literal(end + len(closing))
        elif character == '"':
            literal(skip_string(index))
        elif character == "'" and (character_literal := _CHARACTER.match(source, index)):
            literal(character_literal.end())
        elif character == "`":
            # A syntax quotation `(…) or `(category| …), or a name literal `name / ``name.
            position = index + 1
            while position < size and source[position] == "`":
                position += 1
            if position < size and source[position] == "(":
                literal(skip_quotation(position))
            elif position < size and _IDENTIFIER_START.match(source, position):
                literal(identifier(position)[1])
            else:
                literal(position)
        elif _IDENTIFIER_START.match(source, index):
            parts, end = identifier(index)
            tokens.append(_Token(".".join(parts), line, index - line_start, parts))
            advance(end)
        else:
            tokens.append(_Token(character, line, index - line_start))
            advance(index + 1)
    return tokens


@dataclass
class _Scope:
    namespace: str | None  # The component a namespace adds; None for a section or mutual block.
    public: bool  # A `public section`, or a scope inside one.


def _closing_bracket(tokens: list[_Token], start: int) -> int:
    """The index after the `]` that closes the `[` at `start`."""
    depth = 0
    for position in range(start, len(tokens)):
        if tokens[position].text == "[":
            depth += 1
        elif tokens[position].text == "]":
            depth -= 1
            if depth == 0:
                return position + 1
    return len(tokens)


def _closing_parenthesis(tokens: list[_Token], start: int) -> int:
    depth = 0
    for position in range(start, len(tokens)):
        if tokens[position].text == "(":
            depth += 1
        elif tokens[position].text == ")":
            depth -= 1
            if depth == 0:
                return position + 1
    return len(tokens)


def _name(token: _Token | None) -> tuple[str, ...] | None:
    """The components of an identifier that is a name, not a keyword."""
    if token is None or token.identifier is None or token.text in KEYWORDS:
        return None
    return token.identifier


def _scope_name(tokens: list[_Token], index: int) -> tuple[str, ...] | None:
    """The name of the `section` or `end` at `index`, if it has one: an identifier on its line or
    further right on a later line (Lean's `checkColGt`)."""
    keyword = tokens[index]
    following = tokens[index + 1] if index + 1 < len(tokens) else None
    components = _name(following)
    if components is None or following is None:
        return None
    return components if following.line == keyword.line or following.column > keyword.column else None


def _assigns(tokens: list[_Token], index: int) -> bool:
    """Whether `:=` begins at `index`."""
    return (index + 1 < len(tokens) and tokens[index].text == ":" and tokens[index + 1].text == "="
            and tokens[index].line == tokens[index + 1].line
            and tokens[index + 1].column == tokens[index].column + 1)


def declared_names(source: str) -> list[Declared]:
    """The names `source` declares by name and that another module could declare too, in order.
    See the module's description for what is read and what is left out."""
    return _read(source)[0]


def unnamed_instances(source: str) -> list[int]:
    """The lines of the instances `source` declares without a name (`deriving instance` too),
    other than private ones: Lean names each after its type."""
    return _read(source)[1]


def _read(source: str) -> tuple[list[Declared], list[int]]:
    try:
        tokens = _tokens(source)
    except _Unreadable:
        return [], []
    found: list[Declared] = []
    unnamed: list[int] = []
    scopes: list[_Scope] = []
    is_module = bool(tokens) and tokens[0].text == "module"
    modifiers: set[str] = set()
    index = 1 if is_module else 0
    count = len(tokens)

    def at(position: int) -> _Token | None:
        return tokens[position] if position < count else None

    def namespace() -> list[str]:
        return [scope.namespace for scope in scopes if scope.namespace is not None]

    def exporting() -> bool:
        return bool(scopes) and scopes[-1].public

    while index < count:
        token = tokens[index]
        text = token.text
        if text == "@" and (following := at(index + 1)) is not None and following.text == "[":
            index = _closing_bracket(tokens, index + 1)  # Attributes change no name.
            continue
        if text in MODIFIERS:
            modifiers.add(text)
            index += 1
            continue
        if text == "attribute" and (following := at(index + 1)) is not None and following.text == "[":
            modifiers.clear()
            index = _closing_bracket(tokens, index + 1)
            continue
        if text == "namespace":
            components = _name(at(index + 1))
            if components is None:
                break
            for component in components:
                scopes.append(_Scope(component, exporting()))
            modifiers.clear()
            index += 2
            continue
        if text in {"section", "mutual"}:
            public = exporting() or "public" in modifiers
            components = _scope_name(tokens, index) if text == "section" else None
            if components is not None:
                scopes.extend(_Scope(None, public) for _ in components)
                index += 2
            else:
                scopes.append(_Scope(None, public))
                index += 1
            modifiers.clear()
            continue
        if text == "end":
            components = _scope_name(tokens, index)
            if components is not None:
                closing, index = len(components), index + 2
            else:
                closing, index = 1, index + 1
            if closing > len(scopes):
                break  # Lean would refuse this `end`; read no further.
            del scopes[len(scopes) - closing:]
            modifiers.clear()
            continue
        if text == "deriving" and (following := at(index + 1)) is not None and following.text == "instance":
            unnamed.append(following.line)  # Lean names what `deriving instance` adds.
            modifiers.clear()
            index += 2
            continue
        if text == "class" and (following := at(index + 1)) is not None and following.text in {"inductive", "abbrev"}:
            index += 1
            text = following.text
            token = following
        if text in DECLARATIONS:
            kind = DECLARATIONS[text]
            position = index + 1
            if text == "instance":
                following = at(position)
                if following is not None and following.text == "(" and (inner := at(position + 1)) is not None \
                        and inner.text == "priority":
                    position = _closing_parenthesis(tokens, position)
            name_token = at(position)
            components = _name(name_token)
            if text == "alias" and name_token is not None and name_token.text == "⟨":
                # `alias ⟨mp, mpr⟩ := h` declares each name given.
                names, position = [], position + 1
                while (part := at(position)) is not None and part.text != "⟩":
                    if (parts := _name(part)) is not None:
                        names.append((parts, part))
                    elif part.text not in {",", "_"}:
                        names = []
                        break
                    position += 1
                declared = names if _assigns(tokens, position + 1) else []
            elif text == "alias":
                # `alias name := target`; `alias` alone may be an identifier where Batteries is not imported.
                declared = ([(components, name_token)] if components is not None and name_token is not None
                            and _assigns(tokens, position + 1) else [])
            else:
                declared = [(components, name_token)] if components is not None and name_token is not None else []
            private = "private" in modifiers or (is_module and "public" not in modifiers and not exporting())
            if text == "instance" and not declared and not private:
                unnamed.append(token.line)
            for parts, where in declared:
                if parts[0] == "_root_":
                    if len(parts) == 1:
                        continue
                    full = list(parts[1:])
                else:
                    full = [*namespace(), *parts]
                if not private:
                    found.append(Declared(".".join(full), where.line, kind))
            modifiers.clear()
            index = position + 1
            continue
        modifiers.clear()
        index += 1
    return found, unnamed
