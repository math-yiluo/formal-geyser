"""Whether a candidate's Lean files add, change or remove anything but plain theorems, read from text.

What a definition means is what its text says, and Lean does not check that the text says what was
meant (in the Library a statement is a definition too, `def Foo : Prop := ...`); what a theorem says
is checked by Lean. This reader compares each Lean file a candidate changes with the same file in
the tree the candidate was developed against and reports the first place where the two differ in
anything but plain theorems. No Lean runs here. It is meant to fail closed: where the text leaves a
doubt, it reports a finding.

What it reads, file by file:

- the tokens of the file as declared_names reads them, with every string, raw string, character,
  name literal and syntax quotation kept exactly as written; comments, doc comments, blank lines
  and the spaces at the end of a line are not read;
- the file cut into top-level commands. A command begins at a command keyword outside brackets
  (`def`, `theorem`, `instance`, `structure`, `namespace`, `end`, `notation`, `macro`, ..., the
  commands of Lean, Batteries and Mathlib listed below such as `alias`, and `#eval` and its like), or
  at a token that begins its line no further right than the command before it began, unless that token
  continues a command (`|`, `where`, `with`, `deriving`, `extends`, `termination_by`,
  `decreasing_by`, `:=`, a closing bracket). Attributes `@[...]`, modifiers (`private`,
  `noncomputable`, `local`, `scoped[N]`, ...) and the forms `open ... in`, `set_option ... in`,
  `omit ... in`, `include ... in`, `variable ... in`, `universe ... in` and `attribute [...] ... in`
  belong to the command they precede, also where they stand inside the command before it in front
  of a command keyword. An `open ... in` or `set_option ... in` inside a proof belongs to the proof;
  an `open`, `set_option`, `omit` or `include` without its `in` begins a command;
- a plain theorem is a command headed `theorem`, `lemma` or `example` that is not `unsafe`, whose
  attributes and prefixes do not name `instance` or `default_instance`, and whose body has no
  `where`, no attribute, no modifier (but `open scoped`), no command keyword and no unbalanced
  bracket. Plain theorems are left out, with everything that precedes them in their command;
- what remains is compared command by command, each command as its tokens with the place of each
  token on its line: a change of indentation counts, a command moved down the file by a theorem
  inserted above it does not;
- commands that cannot change how anything else in the file is read are left out before the
  comparison: the inert commands (`module`, `prelude`, `import`, `namespace`, `section`, `end`,
  `mutual`, `open`, `universe`, `variable`, `set_option`, `omit`, `include`, of the shape Lean gives
  them, with no prefix but `public`, `meta`, `private` and `noncomputable`; an `attribute` command
  all of whose attributes are `local` or erased and are ones that add no declaration,
  `attribute [local instance] a` or `attribute [-simp] a b`, not `local to_additive` or
  `local ext`; a `local notation`, `local infix` and their like) after the last other
  command, and a `namespace`, `section` or `mutual` block closed by its `end` that holds nothing but
  inert commands once its theorems are left out. What an inert command does ends with its section,
  its namespace or the file and reaches no other file.

A file is in order when what remains is the same before and after. Otherwise the finding names the
first command that is added or changed, else the first inert command that is added or moved (it can
change how an unchanged definition after it is read), else the first command that is removed, else
the first command that moved.

What it does not see. It reads one file at a time and only its text, so it does not see what an
attribute on a theorem does to what is elaborated after it (`@[simp]` or `@[ext]` changes what a
tactic does in a later definition, here or in a file that imports this one); nor that an `import`
added to a file without definitions brings the imported instances, notations and lemmas into every
file that imports this one; nor that a definition which uses a theorem in a way that depends on its
statement (`Classical.choose h`) means something else when only the theorem's statement changed;
nor a command of its own syntax (a user-defined command, or one not listed below) written indented
under a theorem, which it reads as part of the proof. A check of the compiled modules would see these. `lemma` is read as
Mathlib's command. Only Lean files are compared. Markdown a candidate changes is not read here; a changed
file of any other kind (a lakefile, a toolchain, data) is reported as a finding without being read.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import Any

from .declared_names import (
    KEYWORDS,
    MODIFIERS,
    _closing_bracket,
    _closing_parenthesis,
    _Token,
    _tokens,
    _Unreadable,
)

VERSION = 1

# Keywords that begin a command wherever they stand outside brackets (`deriving` only before
# `instance`). `open` and `set_option` are not among them: inside a proof they are terms or tactics.
_COMMANDS = frozenset({
    "def", "abbrev", "opaque", "axiom", "structure", "class", "inductive", "instance", "theorem", "lemma",
    "example", "namespace", "section", "end", "mutual", "universe", "variable", "attribute", "notation",
    "macro", "syntax", "elab", "macro_rules", "elab_rules", "infix", "infixl", "infixr", "prefix", "postfix",
    "initialize", "builtin_initialize", "export", "irreducible_def", "import",
})
# Commands of Lean, Batteries and Mathlib that are keywords where they are imported, and so begin a
# command wherever they stand outside brackets, like the ones above. Without them one written
# further right than the theorem before it would be read as part of its proof.
_OTHER_COMMANDS = frozenset({
    "alias", "notation3", "declare_syntax_cat", "unif_hint", "add_decl_doc", "binder_predicate", "run_cmd",
    "run_elab", "run_meta", "simproc", "dsimproc", "simproc_decl", "dsimproc_decl", "seal", "unseal",
    "suppress_compilation", "unsuppress_compilation", "compile_inductive", "initialize_simps_projections",
    "library_note", "proof_wanted", "grind_pattern", "register_simp_attr", "register_option",
    "register_label_attr", "declare_aesop_rule_sets", "add_aesop_rules", "erase_aesop_rules",
    "assert_not_exists", "assert_not_imported",
})
# Commands that scope over the next command when an `in` ends them.
_SCOPING = frozenset({"open", "set_option", "omit", "include", "variable", "universe", "attribute"})
_THEOREMS = frozenset({"theorem", "lemma", "example"})
_INERT = frozenset({"module", "prelude", "import", "namespace", "section", "end", "mutual", "open",
                    "universe", "variable", "set_option", "omit", "include"})
_INERT_MODIFIERS = frozenset({"public", "meta", "private", "noncomputable"})
# Attributes that add no declaration when given to a name: given as `local` or erased, what they
# do ends with their scope. (`to_additive`, `simps`, `ext`, `mk_iff` and their like add declarations.)
_LOCAL_ATTRIBUTES = frozenset({"instance", "simp", "reducible", "semireducible", "irreducible", "norm_cast",
                               "push_cast", "fun_prop", "grind"})
# Notation commands: with the prefix `local` and no other, what they add ends with their scope.
_NOTATIONS = frozenset({"notation", "notation3", "infix", "infixl", "infixr", "prefix", "postfix"})
_BRACKETS = frozenset({"(", "[", "{", "⟨", "⦃", "⟦"})
_CLOSING = frozenset({")", "]", "}", "⟩", "⦄", "⟧"})
# Tokens that continue the command before them even at the start of a line.
_CONTINUING = frozenset({"termination_by", "decreasing_by", "where", "deriving", "|", "with", "extends",
                         *_CLOSING})
# A head and the keyword after it that make one command.
_PAIRS = frozenset({("class", "inductive"), ("class", "abbrev"), ("deriving", "instance")})
_OPEN_WORDS = frozenset({"scoped", "hiding", "renaming"})
_OPEN_SYMBOLS = frozenset({"(", ")", "→", ",", "-", ">"})
_LABEL = 80

Form = tuple[tuple[str, int, bool], ...]


def _step(text: str) -> int:
    return 1 if text in _BRACKETS else -1 if text in _CLOSING else 0


@dataclass(frozen=True)
class _Command:
    start: int  # The first token, prefixes included.
    head: int | None  # None when the prefixes run to the end of the file.
    end: int  # Past the last token.


@dataclass(frozen=True)
class _Entry:
    """One command that is not a plain theorem, as it is compared."""
    form: Form
    inert: bool
    label: str
    name: str | None
    line: int
    scope: tuple[str, str | None] | None  # ("namespace" | "section" | "mutual" | "end", its name)


class _Reader:
    """The commands of one source."""

    def __init__(self, source: str):
        self.tokens = _tokens(source, literals=True)
        self.count = len(self.tokens)
        starts = [0]
        starts.extend(index + 1 for index, character in enumerate(source) if character == "\n")
        # The keyword a token can be: an escaped identifier («def») is never one, nor is a name
        # written against a single dot (`(h i).def`, `.end`), which Lean reads as a field.
        self.words = ["" if token.identifier is not None and (
            source[starts[token.line - 1] + token.column] == "«" or self.field(index)) else token.text
                      for index, token in enumerate(self.tokens)]
        ends = [token.line + token.text.count("\n") for token in self.tokens]
        self.first = [index == 0 or ends[index - 1] != token.line for index, token in enumerate(self.tokens)]

    def field(self, index: int) -> bool:
        """Whether the token at `index` is written against a dot that no other dot precedes."""
        if index == 0 or self.tokens[index - 1].text != "." or not self.adjacent(index - 1, self.tokens[index].text):
            return False
        return not (index > 1 and self.tokens[index - 2].text == "." and self.adjacent(index - 2, "."))

    def text(self, index: int) -> str | None:
        return self.tokens[index].text if index < self.count else None

    def adjacent(self, index: int, text: str) -> bool:
        """Whether `text` follows the token at `index` with nothing between them."""
        if index + 1 >= self.count:
            return False
        token, following = self.tokens[index], self.tokens[index + 1]
        return (following.text == text and following.line == token.line
                and following.column == token.column + len(token.text))

    def attribute(self, index: int) -> bool:
        return self.words[index] == "@" and self.adjacent(index, "[")

    def command_word(self, index: int) -> bool:
        """A command keyword, or the `#` of `#eval` and its like (a name written against it)."""
        word = self.words[index]
        if word in _COMMANDS or word in _OTHER_COMMANDS:
            return True
        return (word == "#" and index + 1 < self.count and self.tokens[index + 1].identifier is not None
                and self.adjacent(index, self.tokens[index + 1].text))

    def reserved(self, index: int) -> bool:
        if self.words[index] == "deriving":
            return self.text(index + 1) == "instance"
        return self.command_word(index)

    def offside(self, index: int, column: int) -> bool:
        """Whether the token at `index` begins a command after one that began at `column`, by its
        place at the start of a line."""
        token = self.tokens[index]
        if not self.first[index] or token.column > column:
            return False
        word = self.words[index]
        if word == "deriving":
            return self.text(index + 1) == "instance"
        return word not in _CONTINUING and not (word == ":" and self.adjacent(index, "="))

    def in_end(self, index: int, column: int) -> int | None:
        """Past the `in` that ends the scoping form at `index`, when one does before the form would
        end as a command of its own."""
        depth = 0
        for position in range(index + 1, self.count):
            if self.offside(position, column) or (depth == 0 and self.reserved(position)):
                return None
            if depth == 0 and self.words[position] == "in":
                return position + 1
            depth += _step(self.tokens[position].text)
        return None

    def prefix_end(self, index: int, column: int) -> int:
        """The head of the command whose prefixes begin at `index`."""
        while index < self.count:
            word = self.words[index]
            if self.attribute(index):
                index = _closing_bracket(self.tokens, index + 1)
            elif word in MODIFIERS:
                scoped = word == "scoped" and self.adjacent(index, "[")
                index = _closing_bracket(self.tokens, index + 1) if scoped else index + 1
            elif word in _SCOPING and (after := self.in_end(index, column)) is not None:
                index = after
            else:
                break
        return index

    def begins(self, position: int, head: int) -> bool:
        """Whether a command begins at `position`, outside brackets in the body of the command
        headed at `head`, by what it is."""
        if self.reserved(position):
            return not (position == head + 1 and (self.words[head], self.words[position]) in _PAIRS)
        word = self.words[position]
        if self.attribute(position) or word in MODIFIERS or word in _SCOPING:
            # Prefixes in front of a command keyword belong to that command; a scoping form without
            # its `in` is a command of its own.
            after = self.prefix_end(position, self.tokens[position].column)
            return after == position or (after < self.count and self.reserved(after))
        return False

    def body_end(self, head: int, column: int) -> int:
        depth, position = 0, head + 1
        while position < self.count:
            if self.offside(position, column) or (depth == 0 and self.begins(position, head)):
                break
            depth += _step(self.tokens[position].text)
            position += 1
        return position

    def commands(self) -> list[_Command]:
        found: list[_Command] = []
        index = 0
        while index < self.count:
            column = self.tokens[index].column
            head = self.prefix_end(index, column)
            if head >= self.count:
                found.append(_Command(index, None, self.count))
                break
            end = self.body_end(head, column)
            found.append(_Command(index, head, end))
            index = end
        return found

    def plain_theorem(self, command: _Command) -> bool:
        head = command.head
        if head is None or self.words[head] not in _THEOREMS:
            return False
        if any(self.words[index] in {"unsafe", "instance", "default_instance"}
               for index in range(command.start, head)):
            return False
        depth = 0
        for position in range(head + 1, command.end):
            word = self.words[position]
            if (self.command_word(position) or word in {"where", "deriving"}
                    or (word == "@" and self.text(position + 1) == "[")):
                return False
            if word in MODIFIERS and not (word == "scoped" and self.words[position - 1] == "open"):
                return False
            depth += _step(self.tokens[position].text)
            if depth < 0:
                return False
        return depth == 0

    def name(self, index: int) -> bool:
        return self.tokens[index].identifier is not None and self.words[index] not in KEYWORDS

    def literal(self, index: int) -> bool:
        return self.tokens[index].identifier is None and len(self.tokens[index].text) > 1

    def bracketed(self, body: range, *, names: bool) -> bool:
        """Binders: outside brackets only brackets (and names, with `names`), no command keyword
        anywhere, every bracket closed."""
        depth = 0
        for position in body:
            text = self.tokens[position].text
            if self.command_word(position):
                return False
            if depth == 0 and text not in _BRACKETS and not (names and self.name(position)):
                return False
            depth += _step(text)
            if depth < 0:
                return False
        return depth == 0 and len(body) > 0

    def local_attributes(self, body: range) -> bool:
        """`[local a, -b, ...] name ...`: every attribute local or erased and one that adds no
        declaration, then names only."""
        if len(body) < 4 or self.tokens[body[0]].text != "[":
            return False
        depth, entry, position = 0, True, body[0]
        while position < body.stop:
            text = self.tokens[position].text
            if depth == 1 and entry and not ((self.words[position] == "local" or text == "-")
                                             and self.text(position + 1) in _LOCAL_ATTRIBUTES):
                return False
            entry = (text == "[" and depth == 0) or (text == "," and depth == 1)
            depth += _step(text)
            position += 1
            if depth == 0:
                break
        names = range(position, body.stop)
        return depth == 0 and len(names) > 0 and all(self.name(index) for index in names)

    def quiet(self, body: range) -> bool:
        """No command keyword and every bracket closed."""
        depth = 0
        for position in body:
            if self.command_word(position):
                return False
            depth += _step(self.tokens[position].text)
            if depth < 0:
                return False
        return depth == 0 and len(body) > 0

    def inert(self, command: _Command) -> bool:
        """Whether the command only opens, closes or adjusts a scope, in the shape Lean reads."""
        head = command.head
        if head is None:
            return False
        if self.words[head] == "attribute":
            return head == command.start and self.local_attributes(range(head + 1, command.end))
        if self.words[head] in _NOTATIONS:
            return ([self.words[index] for index in range(command.start, head)] == ["local"]
                    and self.quiet(range(head + 1, command.end)))
        if self.words[head] not in _INERT:
            return False
        if any(self.words[index] not in _INERT_MODIFIERS for index in range(command.start, head)):
            return False
        word, body = self.words[head], range(head + 1, command.end)
        if word in {"module", "prelude", "mutual"}:
            return len(body) == 0
        if word == "namespace":
            return len(body) == 1 and self.name(body[0])
        if word in {"section", "end"}:
            return len(body) <= 1 and all(self.name(index) for index in body)
        if word in {"import", "universe"}:
            return len(body) > 0 and all(self.name(index) for index in body)
        if word == "open":
            depth = 0
            for index in body:
                if not (self.name(index) or self.words[index] in _OPEN_WORDS
                        or self.tokens[index].text in _OPEN_SYMBOLS):
                    return False
                depth += _step(self.tokens[index].text)
                if depth < 0:
                    return False
            return depth == 0 and len(body) > 0
        if word == "set_option":
            line = self.tokens[head].line
            return len(body) >= 2 and all(
                self.tokens[index].line == line
                and (self.name(index) or self.literal(index) or self.tokens[index].text.isdigit()
                     or self.tokens[index].text in {".", "-"}) for index in body)
        return self.bracketed(body, names=word != "variable")

    def label(self, command: _Command) -> str:
        index = command.head if command.head is not None else command.start
        text = self.tokens[index].text
        following = self.text(index + 1)
        if command.head is not None and following is not None:
            if (self.words[index], following) in _PAIRS:
                text += " " + following
            elif text == "#" and self.tokens[index + 1].identifier is not None and self.adjacent(index, following):
                text += following
        return text[:_LABEL]

    def declared(self, command: _Command) -> str | None:
        """The name written after the head, when there is one."""
        head = command.head
        if head is None:
            return None
        position = head + 1
        if (self.words[head], self.text(position)) in _PAIRS:
            position += 1
        if self.words[head] == "instance" and self.text(position) == "(" and self.text(position + 1) == "priority":
            position = _closing_parenthesis(self.tokens, position)
        return self.tokens[position].text if position < command.end and self.name(position) else None

    def entry(self, command: _Command) -> _Entry:
        tokens: list[_Token] = self.tokens
        form = tuple((tokens[index].text, tokens[index].column, self.first[index])
                     for index in range(command.start, command.end))
        inert = self.inert(command)
        scope: tuple[str, str | None] | None = None
        if inert and command.head is not None and self.words[command.head] in {"namespace", "section", "mutual", "end"}:
            following = command.head + 1
            scope = (self.words[command.head], tokens[following].text if following < command.end else None)
        return _Entry(form, inert, self.label(command), self.declared(command), tokens[command.start].line, scope)


def _residue(source: str) -> list[_Entry]:
    """The commands of `source` that are not plain theorems, in order."""
    reader = _Reader(source)
    return [reader.entry(command) for command in reader.commands() if not reader.plain_theorem(command)]


def _closes(opening: tuple[str, str | None] | None, closing: tuple[str, str | None]) -> bool:
    if opening is None:
        return False
    kind, name = opening
    if kind == "namespace":
        return name is not None and closing[1] == name
    if kind == "section":
        return closing[1] == name
    return kind == "mutual" and closing[1] is None


def _effective(entries: list[_Entry]) -> list[_Entry]:
    """The commands that can change how another command of the file is read, or are not inert:
    without blocks closed by their `end` that hold only inert commands (what such a block opens,
    its `end` closes) and without the inert commands after the last other one."""
    removed = [False] * len(entries)
    stack: list[list[Any]] = []  # [index of the opening command, whether all inside is inert]
    for index, entry in enumerate(entries):
        if entry.scope is not None and entry.scope[0] != "end":
            stack.append([index, True])
        elif entry.scope is not None:
            if stack and _closes(entries[stack[-1][0]].scope, entry.scope):
                start, quiet = stack.pop()
                if quiet:
                    for position in range(start, index + 1):
                        removed[position] = True
            else:
                stack.clear()  # A scope this reader cannot match: it removes no block around it.
        elif not entry.inert:
            for frame in stack:
                frame[1] = False
    kept = [entry for entry, gone in zip(entries, removed) if not gone]
    while kept and kept[-1].inert:
        kept.pop()
    return kept


def _finding(reason: str, entry: _Entry | None) -> dict[str, Any]:
    if entry is None:
        return {"reason": reason, "command": "", "line": 0}
    return {"reason": reason, "command": entry.label, "line": entry.line}


def _place(before: list[_Entry], after: list[_Entry]) -> dict[str, Any]:
    """The most useful place to name for two residues that differ."""
    remaining = Counter(entry.form for entry in before)
    new: list[_Entry] = []
    for entry in after:
        if remaining[entry.form]:
            remaining[entry.form] -= 1
        else:
            new.append(entry)
    named = {(entry.label, entry.name) for entry in before}
    for entry in new:
        if not entry.inert:
            return _finding("changed" if (entry.label, entry.name) in named else "added", entry)
    matcher = SequenceMatcher(None, [entry.form for entry in before], [entry.form for entry in after],
                              autojunk=False)
    matched = {block.b + offset for block in matcher.get_matching_blocks() for offset in range(block.size)}
    unmatched = [entry for index, entry in enumerate(after) if index not in matched]
    for entry in unmatched:
        if entry.inert:
            return _finding("context_changed", entry)
    remaining = Counter(entry.form for entry in after)
    missing: list[_Entry] = []
    for entry in before:
        if remaining[entry.form]:
            remaining[entry.form] -= 1
        else:
            missing.append(entry)
    if missing:
        # A definition removed says more than the `import` above it.
        return _finding("removed", next((entry for entry in missing if not entry.inert), missing[0]))
    if unmatched:
        return _finding("context_changed", unmatched[0])
    return _finding("changed", None)


def file_finding(base: str | None, candidate: str | None) -> dict[str, Any] | None:
    """None when the candidate's text adds, changes or removes nothing but plain theorems (see the
    module's description); else {"reason": "added" | "changed" | "context_changed" | "removed" |
    "unreadable", "command": the head keyword or first token of the command (at most 80
    characters), "line": the line of the command's first token, from 1, in the candidate (in the
    base for "removed"; 0 when unreadable)}. `base` is None for a new file, `candidate` None for a
    file the candidate removes."""
    try:
        before = _effective(_residue(base)) if base is not None else []
        after = _effective(_residue(candidate)) if candidate is not None else []
    except _Unreadable:
        return _finding("unreadable", None)
    if [entry.form for entry in before] == [entry.form for entry in after]:
        return None
    return _place(before, after)


def _path_finding(read: Callable[[str], str | None], before: str | None, after: str | None) -> dict[str, Any] | None:
    texts: list[str | None] = []
    for sha in (before, after):
        if sha is None:
            texts.append(None)
            continue
        try:
            text = read(sha)
        except Exception:  # A file that cannot be read is not in order: fail closed.
            text = None
        if text is None:
            return _finding("unreadable", None)
        texts.append(text)
    try:
        return file_finding(texts[0], texts[1])
    except Exception:  # A text this reader cannot follow is not in order: fail closed.
        return _finding("unreadable", None)


def review_finding(read: Callable[[str], str | None], base: Mapping[str, str], candidate: Mapping[str, str],
                   paths: Iterable[str]) -> dict[str, Any]:
    """Whether a candidate adds, changes or removes anything but plain theorems in its Lean files.
    `base` and `candidate` map a path to its content hash, `paths` are the paths the candidate
    contributes, `read(sha)` gives a file's text (None when it cannot be read). Of the paths whose
    hash differs between the two maps, one ending in `.lean` is compared (one absent from `candidate`
    is a file removed), one ending in `.md` is a description and is left alone, and any other is a
    finding by itself, reason `other_file`. Returns {"version", "definitions", "compared"} and, when `definitions` is true,
    the "path", "line", "command" and "reason" of the first finding in path order."""
    compared = 0
    first: dict[str, Any] | None = None
    for path in sorted(set(paths)):
        before, after = base.get(path), candidate.get(path)
        if before == after:
            continue
        if not path.endswith(".lean"):
            # Markdown describes; any other file (a lakefile, a toolchain, data a Lean file
            # reads) can change what the Lean files mean, and nothing here can read it.
            if not path.endswith(".md") and first is None:
                first = {"path": path, **_finding("other_file", None)}
            continue
        compared += 1
        finding = _path_finding(read, before, after)
        if finding is not None and first is None:
            first = {"path": path, **finding}
    result: dict[str, Any] = {"version": VERSION, "definitions": first is not None, "compared": compared}
    if first is not None:
        result.update(first)
    return result
