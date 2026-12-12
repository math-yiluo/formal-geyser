"""Whether a candidate's Lean files change anything but plain theorems, read from text
(definition_changes). No Lean runs here."""
from __future__ import annotations

import random

import pytest

from formal_geyser.declared_names import _tokens
from formal_geyser.definition_changes import file_finding, review_finding


def reason(base: str | None, candidate: str | None) -> str | None:
    found = file_finding(base, candidate)
    return None if found is None else found["reason"]


BASE = """import Mathlib.Data.Nat.Basic

namespace Foo

/-- The double. -/
def double (n : ℕ) : ℕ := 2 * n

theorem double_zero : double 0 = 0 := by
  simp [double]

def triple (n : ℕ) : ℕ := 3 * n

theorem triple_zero : triple 0 = 0 := rfl

end Foo
"""


def insert_before(text: str, anchor: str, addition: str) -> str:
    assert text.count(anchor) == 1, anchor
    return text.replace(anchor, addition + anchor)


THEOREMS_ONLY = """import Mathlib.Data.Nat.Basic
import Mathlib.Order.Basic

universe u v

open Nat Function

set_option autoImplicit false

noncomputable section

namespace Foo.Bar

variable {α : Type u} [Inhabited α] (n : ℕ)

/-- A doc comment with def fake : ℕ := 0 in it. -/
theorem add_zero' : n + 0 = n := by
  simp

@[simp] lemma zero_add' : 0 + n = n := Nat.zero_add n

example : (2 : ℕ) + 2 = 4 := rfl

end Foo.Bar

end
"""


def test_a_new_file_of_theorems_only_needs_nothing():
    assert file_finding(None, THEOREMS_ONLY) is None
    assert file_finding(None, "") is None


@pytest.mark.parametrize(("command", "label"), [
    ("def f : ℕ := 1", "def"),
    ("abbrev T := ℕ", "abbrev"),
    ("structure P where\n  x : ℕ", "structure"),
    ("class C (α : Type) where\n  op : α → α", "class"),
    ("class inductive CI | a", "class inductive"),
    ("inductive I\n  | a\n  | b", "inductive"),
    ("instance named : Inhabited ℕ := ⟨0⟩", "instance"),
    ("instance : Inhabited ℕ := ⟨0⟩", "instance"),
    ("instance (priority := 100) : Inhabited ℕ := ⟨0⟩", "instance"),
    ("instance (priority := low) prioritized : Inhabited ℕ := ⟨0⟩", "instance"),
    ("scoped instance : Inhabited ℕ := ⟨0⟩", "instance"),
    ("axiom ax : 1 = 2", "axiom"),
    ("opaque o : ℕ", "opaque"),
    ('notation "𝔽" => ℕ', "notation"),
    ('scoped[Foo] notation "𝔽" => ℕ', "notation"),
    ('macro "triv" : tactic => `(tactic| trivial)', "macro"),
    ('syntax "foo" : term', "syntax"),
    ('infixl:65 " +' + "'" + ' " => HAdd.hAdd', "infixl"),
    ("attribute [simp] Nat.add_comm", "attribute"),
    ("deriving instance Repr for Nat", "deriving instance"),
    ("alias foo := Nat.add_comm", "alias"),
    ("irreducible_def k : ℕ := 1", "irreducible_def"),
    ("assert_not_exists Real", "assert_not_exists"),
    ("#eval 1 + 1", "#eval"),
    ("export Nat (succ)", "export"),
    ("initialize counter : IO.Ref ℕ ← IO.mkRef 0", "initialize"),
    ("unsafe theorem u : True := trivial", "theorem"),
    ("@[instance] theorem i : Nonempty ℕ := ⟨0⟩", "theorem"),
    ("@[simp, default_instance] theorem i : Nonempty ℕ := ⟨0⟩", "theorem"),
    ("theorem w : True ∧ True where\n  left := trivial\n  right := trivial", "theorem"),
    ("theorem w : True := by\n  exact aux\nwhere aux : True := trivial", "theorem"),
])
def test_a_new_file_with_anything_but_theorems_is_found(command, label):
    source = f"import Mathlib\n\n{command}\n\ntheorem t : True := trivial\n"
    assert file_finding(None, source) == {"reason": "added", "command": label, "line": 3}


@pytest.mark.parametrize("candidate", [
    # A theorem added between two definitions.
    insert_before(BASE, "def triple", "theorem double_one : double 1 = 2 := by\n  simp [double]\n\n"),
    # A proof rewritten.
    BASE.replace("  simp [double]\n", "  unfold double\n  rfl\n"),
    # A theorem removed.
    BASE.replace("theorem triple_zero : triple 0 = 0 := rfl\n\n", ""),
    # Comments and doc comments changed.
    BASE.replace("/-- The double. -/", "/-- Twice `n`. -/\n-- a note\n/- a block\ncomment -/"),
    # Blank lines added and removed.
    BASE.replace("\n\n", "\n").replace("def triple", "\n\n\ndef triple"),
    # Spaces at the end of lines.
    BASE.replace("2 * n\n", "2 * n   \n"),
])
def test_theorems_comments_and_blank_lines_change_nothing(candidate):
    assert candidate != BASE
    assert file_finding(BASE, candidate) is None


@pytest.mark.parametrize(("base", "candidate"), [
    (BASE, BASE.replace("2 * n", "n + n")),
    (BASE, BASE.replace("(n : ℕ) : ℕ := 2", "{n : ℕ} : ℕ := 2")),
    ('def msg : String := "a"\n', 'def msg : String := "b"\n'),
    ('def msg : String := "a -- b"\n', 'def msg : String := "a -- c"\n'),
    ('def msg : String := r#"a"#\n', 'def msg : String := r#"b"#\n'),
    ("def c : Char := 'a'\n", "def c : Char := 'b'\n"),
    ("def n : Lean.Name := `a\n", "def n : Lean.Name := `b\n"),
    ("def q := `(term| 1)\n", "def q := `(term| 2)\n"),
    ('def run : IO Unit := do\n  IO.println "a"\n  IO.println "b"\n',
     'def run : IO Unit := do\n  IO.println "a"\n    IO.println "b"\n'),
    ("def x : ℕ := by\n  exact 1\n", "def x : ℕ := by\n    exact 1\n"),
    ("def x : ℕ := 1\n", "def x : ℕ := 1 -- one\n  + 0\n"),
    ("instance : Inhabited ℕ where\n  default := 0\n", "instance : Inhabited ℕ where\n  default := 1\n"),
    ("structure P where\n  x : ℕ\n", "structure P where\n  x : ℤ\n"),
    ("def x : ℕ := «theorem» + 1\n", "def x : ℕ := «theorem» + 2\n"),
])
def test_a_changed_definition_is_found(base, candidate):
    assert reason(base, candidate) == "changed"


def test_definitions_added_removed_and_renamed():
    added = insert_before(BASE, "end Foo", "def quadruple (n : ℕ) : ℕ := 4 * n\n\n")
    assert file_finding(BASE, added) == {"reason": "added", "command": "def", "line": 15}
    removed = BASE.replace("def triple (n : ℕ) : ℕ := 3 * n\n\n", "")
    assert file_finding(BASE, removed) == {"reason": "removed", "command": "def", "line": 11}
    assert reason(BASE, BASE.replace("def triple", "def treble")) == "added"


def test_a_theorem_turned_into_a_definition_and_back():
    theorem, definition = "theorem foo : True := trivial\n", "def foo : True := trivial\n"
    assert reason(theorem, definition) == "added"
    assert file_finding(definition, theorem) == {"reason": "removed", "command": "def", "line": 1}


def test_a_change_of_context_before_a_definition_is_found():
    imported = BASE.replace("import Mathlib.Data.Nat.Basic\n", "import Mathlib.Data.Nat.Basic\nimport Mathlib.Order.Basic\n")
    assert file_finding(BASE, imported) == {"reason": "context_changed", "command": "import", "line": 2}
    opened = insert_before(BASE, "/-- The double", "open Nat\n\n")
    assert file_finding(BASE, opened) == {"reason": "context_changed", "command": "open", "line": 5}
    varied = insert_before(BASE, "def triple", "variable (m : ℕ)\n\n")
    assert reason(BASE, varied) == "context_changed"
    assert reason(BASE, BASE.replace("namespace Foo\n", "namespace Foo\nset_option autoImplicit true\n")) \
        == "context_changed"
    # The same context moved below a definition.
    moved = "open Nat\ndef x := succ 0\ndef y := 1\n"
    assert reason(moved, "def x := succ 0\nopen Nat\ndef y := 1\n") == "context_changed"


def test_a_change_of_context_reaching_no_definition_needs_nothing():
    lines = THEOREMS_ONLY.replace("open Nat Function\n", "open Nat Function Set\nopen scoped Classical\n")
    assert file_finding(THEOREMS_ONLY, lines) is None
    assert file_finding(THEOREMS_ONLY, THEOREMS_ONLY.replace("import Mathlib.Order.Basic\n", "")) is None
    # After the last definition, or in a section of its own, a scope command reaches no definition.
    assert file_finding(BASE, BASE + "\nopen Nat\nvariable (k : ℕ)\ntheorem late : True := trivial\n") is None
    section = "section\nvariable (m : ℕ)\nopen Nat\n\ntheorem uses (h : m = 1) : m = 1 := h\n\nend\n\n"
    assert file_finding(BASE, insert_before(BASE, "def triple", section)) is None
    namespace = "namespace Inner\nopen Classical in\ntheorem t : True := trivial\nend Inner\n\n"
    assert file_finding(BASE, insert_before(BASE, "def triple", namespace)) is None
    # An unmatched `end` removes no block around it.
    assert reason(BASE, insert_before(BASE, "def triple", "section\nopen Nat\nend Other\n")) == "context_changed"


@pytest.mark.parametrize("theorem", [
    "set_option maxHeartbeats 400000 in\ntheorem big : True := trivial",
    "set_option maxHeartbeats 400000 in theorem big : True := trivial",
    "open Classical in\ntheorem cl (p : Prop) : p ∨ ¬p := em p",
    "open scoped Classical in\nset_option linter.unusedVariables false in\ntheorem cl (p : Prop) : p ∨ ¬p := em p",
    "omit [Inhabited α] in\ntheorem om : True := trivial",
    "include h in\ntheorem inc : True := trivial",
    "attribute [local simp] Nat.add_comm in\ntheorem att : True := trivial",
    "@[simp] private theorem pv : True := trivial",
    "@[to_additive] theorem ta : True := trivial",
    "/-- doc -/\n@[simp, norm_cast]\nprotected lemma lm : True := trivial",
    "nonrec theorem nr : True := trivial",
    "example : True := trivial",
    "example : ℕ := 3",
    "mutual\ntheorem ev_ok : True := trivial\ntheorem od_ok : True := trivial\nend",
])
def test_theorems_with_their_prefixes_change_nothing(theorem):
    assert file_finding(BASE, insert_before(BASE, "def triple", theorem + "\n\n")) is None


def test_scope_forms_inside_a_proof_do_not_end_it():
    proofs = """theorem inner (p : Prop) : p ∨ ¬p := by
  open Classical in
  exact em p

theorem inner2 : True := by
  set_option maxRecDepth 2000 in
  trivial

theorem inner3 : True := by
  open scoped Classical in exact trivial

"""
    assert file_finding(BASE, insert_before(BASE, "def triple", proofs)) is None


@pytest.mark.parametrize("proof", [
    "by\n  rw [(h 0).def]\n  exact (e 0).2\n",
    "\n  (h 0).def\n",
    "by\n  exact h.1.end\n",
    "by\n  exact .instance\n",
    "by\n  exact (f x |>.prefix)\n",
])
def test_a_field_named_like_a_keyword_is_no_command(proof):
    assert file_finding(BASE, insert_before(BASE, "end Foo", "theorem f : True := " + proof + "\n")) is None


def test_a_keyword_after_two_dots_or_a_spaced_dot_is_a_keyword():
    for addition in ("theorem f : True := (trivial ..def sneaky : ℕ := 1)\n",
                     "theorem f : True := trivial . def sneaky : ℕ := 1\n",
                     "theorem f : True := trivial .\ndef sneaky : ℕ := 1\n"):
        assert reason(BASE, insert_before(BASE, "end Foo", addition + "\n")) == "added", addition


def test_termination_clauses_at_the_line_start_stay_with_their_theorem():
    theorem = "theorem wf (n : ℕ) : n = n := by\n  cases n <;> rfl\ntermination_by n\ndecreasing_by simp\n\n"
    assert file_finding(BASE, insert_before(BASE, "def triple", theorem)) is None


@pytest.mark.parametrize(("addition", "label"), [
    ("theorem t : True := trivial\ndef sneaky : ℕ := 1\n", "def"),
    ("theorem t : True := trivial def sneaky : ℕ := 1\n", "def"),
    ("theorem t : True := trivial @[simp] def sneaky : ℕ := 1\n", "def"),
    ("theorem t : True := by\n  trivial\n  def sneaky : ℕ := 1\n", "def"),
    ("theorem t : True := by\n  trivial\n  instance : Inhabited ℕ := ⟨1⟩\n", "instance"),
    ("theorem t : True := trivial\nattribute [simp] Nat.add_comm\n", "attribute"),
    ("theorem t : True := trivial\n#eval 1\n", "#eval"),
    ("theorem t : True := trivial\nnotation \"𝔽\" => ℕ\n", "notation"),
    # A definition inside an unbalanced bracket keeps the theorem from being plain.
    ("theorem t : True := (trivial def sneaky : ℕ := 1)\n", "theorem"),
    # Commands that are no reserved word, written further right than the theorem or on its line.
    ("theorem t : True := by\n  trivial\n  alias sneaky := Nat.succ\n", "alias"),
    ("theorem t : True := trivial alias sneaky := Nat.succ\n", "alias"),
    ("theorem t : True := by\n  trivial\n  #eval 1\n", "#eval"),
    ("theorem t : True := by\n  trivial\n  notation3 \"𝔽\" => ℕ\n", "notation3"),
    ("theorem t : True := by\n  trivial\n  unseal Nat.add in\n  def sneaky : ℕ := 1\n", "unseal"),
    ("theorem t : True := (by trivial; run_cmd pure ())\n", "theorem"),
])
def test_a_definition_after_a_theorem_is_found(addition, label):
    found = file_finding(BASE, insert_before(BASE, "end Foo", addition + "\n"))
    assert found is not None and found["reason"] == "added" and found["command"] == label


def test_prefixes_written_inside_a_theorem_belong_to_the_definition_after_it():
    base = "theorem t : True := by\n  trivial\n  @[simp] def d : ℕ := 1\n"
    assert reason(base, base.replace("@[simp]", "@[reducible]")) == "changed"
    base = "theorem t : True := by\n  trivial\n  open Nat in\n  def d : ℕ := succ 0\n"
    assert reason(base, base.replace("open Nat in", "open Int in")) == "changed"
    # An `open` without `in` under a theorem is a command of its own.
    base = "theorem t : True := by\n  trivial\ndef d : ℕ := 1\n"
    found = file_finding(base, base.replace("  trivial\n", "  trivial\n    open Nat\n"))
    assert found == {"reason": "context_changed", "command": "open", "line": 3}


def test_mutual_blocks_of_theorems_and_of_definitions():
    theorems = "mutual\ntheorem a : True := trivial\ntheorem b : True := trivial\nend\n"
    assert file_finding(None, theorems) is None
    assert file_finding(BASE, insert_before(BASE, "def triple", theorems)) is None
    definitions = "mutual\ndef ev : ℕ → Bool\n  | 0 => true\n  | n+1 => od n\ndef od : ℕ → Bool\n  | 0 => false\n  | n+1 => ev n\nend\n"
    assert reason(None, definitions) == "added"
    assert reason(definitions, definitions.replace("| 0 => false", "| 0 => true")) == "changed"


def test_module_files_with_public_sections():
    source = """module

public import Mathlib.Data.Nat.Basic
meta import Mathlib.Tactic.Ring

public section

namespace Foo

theorem a : True := trivial

end Foo

end
"""
    assert file_finding(None, source) is None
    assert file_finding(source, source.replace("theorem a : True := trivial", "theorem a : 1 = 1 := rfl")) is None
    found = file_finding(source, source.replace("namespace Foo\n", "namespace Foo\n\npublic def b : ℕ := 1\n"))
    assert found == {"reason": "added", "command": "def", "line": 10}


def test_nested_namespaces():
    source = "namespace A\nnamespace B.C\ntheorem x : True := trivial\nend B.C\nsection S\ntheorem y : True := trivial\nend S\nend A\n"
    assert file_finding(None, source) is None
    assert reason(None, source.replace("theorem y : True := trivial", "def y : ℕ := 1")) == "added"


def test_unreadable_text_is_found():
    assert file_finding(None, "def a := 1\n/- open\ndef b := 2\n") == {"reason": "unreadable", "command": "", "line": 0}
    assert reason("theorem t : True := trivial\n", 'theorem t : True := by\n  trivial\n  "unterminated\n') == "unreadable"
    assert reason('def s := "a\n', "def s := 1\n") == "unreadable"


def test_commands_indented_inside_a_section():
    base = "section\n  theorem a : True := trivial\n  def b : ℕ := 1\nend\n"
    assert file_finding("section\n  theorem a : True := trivial\nend\n", base) == {
        "reason": "added", "command": "def", "line": 3}
    opened = base.replace("  def b", "  open Nat\n  def b")
    assert file_finding(base, opened) == {"reason": "context_changed", "command": "open", "line": 3}
    proved = base.replace("trivial\n", "by\n    trivial\n")
    assert file_finding(base, proved) is None


def test_scope_commands_of_another_shape_are_not_inert():
    # Lean's `variable` takes binders only: a name after them is something else.
    added = THEOREMS_ONLY.replace("(n : ℕ)\n", "(n : ℕ)\n  register_thing n\n")
    assert file_finding(THEOREMS_ONLY, added) == {"reason": "added", "command": "variable", "line": 14}
    # `set_option` is one line.
    added = THEOREMS_ONLY.replace("set_option autoImplicit false\n", "set_option autoImplicit false\n  my_command\n")
    assert reason(THEOREMS_ONLY, added) == "added"
    # A prefix other than `public`, `meta`, `private` or `noncomputable` makes a scope command count.
    assert reason(THEOREMS_ONLY, THEOREMS_ONLY.replace("open Nat Function", "@[simp] open Nat Function")) == "added"
    # `#guard_msgs in` is read as a command of its own (the doc comment above it is not read).
    guarded = insert_before(THEOREMS_ONLY, "end Foo.Bar", "/-- info: 2 -/\n#guard_msgs in\n#eval 2\n\n")
    assert file_finding(THEOREMS_ONLY, guarded) == {"reason": "added", "command": "#guard_msgs", "line": 25}


LOCAL_SCOPE = [
    "attribute [local instance] Classical.propDecidable\n",
    "attribute [local instance 20000] Foo.inst\n",
    "attribute [local instance high, local simp] Foo.inst Bar.inst\n",
    "attribute [-instance] Foo.inst Bar.inst\n",
    "attribute [-simp] Nat.add_comm\n",
    "local notation \"𝔽\" => ℕ\n",
    "local notation \"rad(\" L \")\" => Foo.range (L + 1)\n",
    "local infixl:65 \" ⊹ \" => Nat.add\n",
    "local notation3 \"𝔾\" => ℤ\n",
]


@pytest.mark.parametrize("command", LOCAL_SCOPE)
def test_local_attributes_and_notations_reaching_no_definition_need_nothing(command):
    # In a file of theorems only, after the last definition, and in a block of theorems.
    assert file_finding(THEOREMS_ONLY, insert_before(THEOREMS_ONLY, "universe u v", command + "\n")) is None
    assert file_finding(None, insert_before(THEOREMS_ONLY, "universe u v", command + "\n")) is None
    assert file_finding(BASE, insert_before(BASE, "theorem triple_zero", command + "\n")) is None
    block = "section\n" + command + "theorem s : True := trivial\nend\n\n"
    assert file_finding(BASE, insert_before(BASE, "/-- The double. -/", block)) is None


@pytest.mark.parametrize("command", LOCAL_SCOPE)
def test_local_attributes_and_notations_before_a_definition_are_found(command):
    found = file_finding(BASE, insert_before(BASE, "def triple", command + "\n"))
    assert found is not None and found["reason"] == "context_changed" and found["line"] == 11


@pytest.mark.parametrize(("command", "label"), [
    ("attribute [instance] Foo.inst\n", "attribute"),
    ("attribute [local instance, simp] Foo.inst\n", "attribute"),
    ("attribute [scoped instance] Foo.inst\n", "attribute"),
    # Attributes that add declarations, also when local.
    ("attribute [local to_additive] Foo.inst\n", "attribute"),
    ("attribute [local instance, local ext] Foo.inst\n", "attribute"),
    ("attribute [local simps] Foo.inst\n", "attribute"),
    ("attribute [local instance] Foo.inst in\ndef sneaky : ℕ := 1\n", "def"),
    ("attribute [local instance]\n", "attribute"),
    ("attribute [local instance] Foo.inst (1)\n", "attribute"),
    ("@[simp] attribute [local instance] Foo.inst\n", "attribute"),
    ("notation \"𝔽\" => ℕ\n", "notation"),
    ("scoped notation \"𝔽\" => ℕ\n", "notation"),
    ("local macro \"triv\" : tactic => `(tactic| trivial)\n", "macro"),
    ("local notation \"𝔽\" => (ℕ\n", "notation"),
    ("local instance : Inhabited ℕ := ⟨1⟩\n", "instance"),
])
def test_attributes_and_notations_that_are_not_local_are_found(command, label):
    found = file_finding(THEOREMS_ONLY, insert_before(THEOREMS_ONLY, "universe u v", command + "\n"))
    assert found is not None and found["reason"] == "added" and found["command"] == label


def test_deleting_a_file():
    assert file_finding(THEOREMS_ONLY, None) is None
    assert file_finding(BASE, None) == {"reason": "removed", "command": "def", "line": 6}


def test_deriving_clauses_and_instances():
    base = "structure P where\n  x : ℕ\nderiving Repr\n"
    assert reason(base, base.replace("deriving Repr", "deriving Repr, DecidableEq")) == "changed"
    found = file_finding(base, base + "deriving instance BEq for P\n")
    assert found == {"reason": "added", "command": "deriving instance", "line": 4}
    named = "instance (priority := 100) instFoo : Inhabited ℕ := ⟨0⟩\n"
    assert reason(named, named.replace("⟨0⟩", "⟨1⟩")) == "changed"


MATHLIB_STYLE = """theorem sum_range_id_mul_two (n : ℕ) :
    (∑ i ∈ Finset.range n, i) * 2 = n * (n - 1) := by
  induction n with
  | zero => simp
  | succ n ih =>
    rw [Finset.sum_range_succ, add_mul, ih]
    cases n with
    | zero => rfl
    | succ n => simp [Nat.succ_sub_one, Nat.mul_comm]; ring

lemma exists_pair (h : ∃ a b : ℕ, a < b) : ∃ p : ℕ × ℕ, p.1 < p.2 := by
  obtain ⟨a, b, hab⟩ := h
  exact ⟨⟨a, b⟩, hab⟩

theorem le_chain {a b c : ℕ} (h₁ : a ≤ b) (h₂ : b ≤ c) : a ≤ c :=
  calc a ≤ b := h₁
    _ ≤ c := h₂

theorem maps (f : ℕ → ℕ) (hf : ∀ x, f x = x) : (fun x ↦ f x) = id := by
  funext x
  have key : f x = x := hf x
  · simpa using key

theorem structure_braces : ({ fst := 1, snd := 2 } : ℕ × ℕ).1 = 1 := by
  show ({ fst := 1, snd := 2 } : ℕ × ℕ).fst = 1
  rfl

theorem by_cases_match (n : ℕ) : n = 0 ∨ 0 < n := by
  match n with
  | 0 => exact Or.inl rfl
  | k + 1 =>
    right
    exact Nat.succ_pos k

@[simp]
theorem with_attribute_line (s : Finset ℕ) :
    s.card = s.card := by
  refine ?_
  rfl

"""


def test_mathlib_style_proofs_leak_no_command():
    assert file_finding(BASE, insert_before(BASE, "def triple", MATHLIB_STYLE)) is None
    assert file_finding(None, MATHLIB_STYLE) is None
    edited = MATHLIB_STYLE.replace("  funext x\n", "  ext x\n").replace("exact ⟨⟨a, b⟩, hab⟩", "exact ⟨(a, b), hab⟩")
    assert file_finding(insert_before(BASE, "def triple", MATHLIB_STYLE), insert_before(BASE, "def triple", edited)) is None


THEOREM_TEMPLATES = [
    "theorem t{i} : True := trivial\n",
    "@[simp] lemma t{i} (n : ℕ) : n + 0 = n := by\n  simp\n",
    "theorem t{i} (a b : ℕ) (h : a = b) :\n    b = a := by\n  obtain rfl := h\n  rfl\n",
    "open Classical in\ntheorem t{i} (p : Prop) : p ∨ ¬p := em p\n",
    "set_option maxHeartbeats 400000 in\n/-- doc -/\nprivate theorem t{i} : (⟨1, 2⟩ : ℕ × ℕ).1 = 1 := rfl\n",
    "theorem t{i} : ∀ n : ℕ, n = n := fun n ↦ by\n  cases n\n  · rfl\n  · rfl\n",
]
DEFINITION_TEMPLATES = [
    "def d{i} (n : ℕ) : ℕ :=\n  n + {i}\n",
    "abbrev d{i} : Type := Fin ({i} + 1)\n",
    "noncomputable def d{i} : ℕ := Classical.choice ⟨{i}⟩\n",
    "instance d{i} : Inhabited (Fin ({i} + 1)) := ⟨0⟩\n",
    "structure D{i} where\n  x : Fin ({i} + 1)\n",
    "def d{i} : ℕ → ℕ\n  | 0 => {i}\n  | n + 1 => n\n",
    'def d{i} : String := "s{i}"\n',
]


def generated(rng: random.Random, count: int) -> list[tuple[bool, str]]:
    parts = []
    for index in range(count):
        if rng.random() < 0.5:
            parts.append((True, rng.choice(THEOREM_TEMPLATES).format(i=index)))
        else:
            parts.append((False, rng.choice(DEFINITION_TEMPLATES).replace("{i}", str(index))))
    return parts


def assemble(parts: list[tuple[bool, str]]) -> str:
    return "import Mathlib\n\nnamespace Gen\n\n" + "\n".join(text for _, text in parts) + "\nend Gen\n"


@pytest.mark.parametrize("seed", range(6))
def test_inserting_or_deleting_theorems_anywhere_changes_nothing_and_any_definition_change_is_found(seed):
    rng = random.Random(seed)
    parts = generated(rng, 10)
    base = assemble(parts)
    for index, (theorem, text) in enumerate(parts):
        if theorem:
            assert file_finding(base, assemble(parts[:index] + parts[index + 1:])) is None, (seed, index)
        else:
            changed = text.replace(str(index), str(index + 100))
            assert changed != text
            found = file_finding(base, assemble(parts[:index] + [(False, changed)] + parts[index + 1:]))
            assert found is not None and found["reason"] in {"changed", "added"}, (seed, index)
            removed = file_finding(base, assemble(parts[:index] + parts[index + 1:]))
            assert removed is not None and removed["reason"] == "removed", (seed, index)
    for position in range(len(parts) + 1):
        theorem = rng.choice(THEOREM_TEMPLATES).format(i=1000 + position)
        assert file_finding(base, assemble(parts[:position] + [(True, theorem)] + parts[position:])) is None


def test_review_finding_over_several_paths():
    texts = {"base-def": BASE, "cand-def": BASE.replace("2 * n", "n + n"), "thm": THEOREMS_ONLY,
             "thm2": THEOREMS_ONLY.replace("  simp\n", "  omega\n"), "doc": "# notes"}
    read = texts.get
    base = {"A.lean": "thm", "B.lean": "base-def", "C.lean": "thm", "notes.md": "doc"}
    candidate = {"A.lean": "thm2", "B.lean": "base-def", "C.lean": "thm", "notes.md": "other", "D.lean": "thm"}
    paths = ["notes.md", "D.lean", "A.lean", "B.lean", "C.lean"]
    assert review_finding(read, base, candidate, paths) == {"version": 1, "definitions": False, "compared": 2}
    candidate["B.lean"] = "cand-def"
    assert review_finding(read, base, candidate, paths) == {
        "version": 1, "definitions": True, "compared": 3, "path": "B.lean", "line": 6, "command": "def",
        "reason": "changed"}
    # A blob that cannot be read is a finding; a path absent from both is skipped.
    candidate["A.lean"] = "missing"
    assert review_finding(read, base, candidate, [*paths, "E.lean"]) == {
        "version": 1, "definitions": True, "compared": 3, "path": "A.lean", "line": 0, "command": "",
        "reason": "unreadable"}

    def failing(sha: str) -> str | None:
        raise OSError("gone")
    assert review_finding(failing, base, candidate, ["A.lean"])["reason"] == "unreadable"
    # A file removed by the candidate.
    assert review_finding(read, base, {}, ["C.lean"]) == {"version": 1, "definitions": False, "compared": 1}
    assert review_finding(read, base, {}, ["B.lean"])["reason"] == "removed"


def test_literal_tokens_are_kept_only_on_request():
    source = 'def s := "a" ++ r#"b"# -- c\ndef t := \'x\'\ndef u := `n\ndef v := `(term| 1)\n'
    plain = [token.text for token in _tokens(source)]
    assert '"a"' not in plain and "x" not in plain and "c" not in plain
    kept = [token.text for token in _tokens(source, literals=True)]
    assert {'"a"', 'r#"b"#', "'x'", "`n", "`(term| 1)"} <= set(kept) and "c" not in kept
    assert [token.text for token in _tokens(source, literals=True) if token.identifier is not None] == \
        [token.text for token in _tokens(source) if token.identifier is not None]


def test_a_changed_file_that_is_neither_lean_nor_markdown_is_a_finding():
    texts = {"thm": THEOREMS_ONLY, "thm2": THEOREMS_ONLY.replace("  simp\n", "  omega\n"), "base-def": BASE,
             "cand-def": BASE.replace("2 * n", "n + n")}
    read = texts.get
    base = {"A.lean": "thm", "lakefile.toml": "lake", "lean-toolchain": "tc", "notes.md": "doc", "data/table.json": "j"}
    paths = ["A.lean", "lakefile.toml", "lean-toolchain", "notes.md", "data/table.json"]
    # Listed and unchanged, or Markdown: nothing to find.
    assert review_finding(read, base, {**base, "A.lean": "thm2", "notes.md": "doc2"}, paths) == {
        "version": 1, "definitions": False, "compared": 1}
    for path in ("lakefile.toml", "lean-toolchain", "data/table.json"):
        assert review_finding(read, base, {**base, path: "changed"}, paths) == {
            "version": 1, "definitions": True, "compared": 0, "path": path, "line": 0, "command": "",
            "reason": "other_file"}
    # A file of another kind that is added or removed counts as well.
    added = review_finding(read, base, {**base, "scripts/run.sh": "new"}, [*paths, "scripts/run.sh"])
    assert (added["path"], added["reason"]) == ("scripts/run.sh", "other_file")
    removed = {key: value for key, value in base.items() if key != "lean-toolchain"}
    assert review_finding(read, base, removed, paths)["path"] == "lean-toolchain"
    # The first finding in path order is the one named.
    both = review_finding(read, {**base, "B.lean": "base-def"}, {**base, "B.lean": "cand-def", "lakefile.toml": "x"},
                          [*paths, "B.lean"])
    assert (both["path"], both["reason"], both["compared"]) == ("B.lean", "changed", 1)
