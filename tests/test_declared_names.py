"""The names a Lean source declares by name, read from its text (declared_names).

No Lean runs here. RICH below was compiled with Lean 4.34.0 and its compiled
names read with lean_tools/ModuleNames.lean: every name the reader gives was among them, with
the same kind (COMPILED holds those it reads).
"""
from __future__ import annotations

from formal_geyser.declared_names import declared_names, unnamed_instances


def names(source: str) -> list[str]:
    return [item.name for item in declared_names(source)]


RICH = '''import T.Base
/-! module doc with def fake : Nat := 0 -/
namespace Alpha
/-- doc: theorem fake2 : True -/
def one : Nat := 1
theorem one_eq : one = 1 := rfl
@[simp] theorem one_simp : one = 1 := rfl
protected def two : Nat := 2
private def hidden : Nat := 3
noncomputable def nc : Nat := 4
instance instNamed : Foo Nat := ⟨5⟩
instance (priority := 100) instPrio : Foo Int := ⟨6⟩
instance : Foo String := ⟨7⟩
local instance instLocalNamed : Foo Unit := ⟨8⟩
@[instance] def viaAttribute : Foo Char := ⟨9⟩
attribute [local instance] viaAttribute
def _root_.rootThing : Nat := 9
def Beta.inner : Nat := 10
namespace Gamma.Delta
def deep : Nat := 11
end Gamma.Delta
section
variable (n : Nat)
def inSection := n
end
section Named
def inNamed : Nat := 12
end Named
mutual
def ev : Nat → Bool | 0 => true | n+1 => od n
def od : Nat → Bool | 0 => false | n+1 => ev n
end
structure Point where
  x : Nat
inductive Color | red | green
class Shape (α : Type) where area : α → Nat
class inductive Tag | t
abbrev MyNat := Nat
opaque secret : Nat
set_option linter.unusedVariables false in
theorem withOption (h : True) : True := trivial
open Nat in
def withOpen : Nat := succ 0
example : True := trivial
def «weird name» : Nat := 13
def «plain» : Nat := 15
def strTest : String := "def notAName : Nat := 0"
def charTest : Char := 'd'
theorem univ.{u} (α : Sort u) : α = α := rfl
instance instNE : Nonempty Color := ⟨.red⟩
instance : Nonempty Point := ⟨⟨0⟩⟩
partial def loop (n : Nat) : Nat := loop n
unsafe def unsafeThing : Nat := 0
nonrec theorem one_eq' : one = 1 := rfl
def withWhere : Nat := helper where helper : Nat := 1
end Alpha
def topLevel : Nat := 14
deriving instance Repr for Alpha.Point
noncomputable section
def inNoncomputable : Nat := 16
end
'''

# The names Lean 4.34 compiled from RICH that the reader reads, theorems marked.
COMPILED = {
    "Alpha.one": False, "Alpha.one_eq": True, "Alpha.one_simp": True, "Alpha.two": False, "Alpha.nc": False,
    "Alpha.instNamed": False, "Alpha.instPrio": False, "Alpha.instLocalNamed": False,
    "Alpha.viaAttribute": False, "rootThing": False, "Alpha.Beta.inner": False,
    "Alpha.Gamma.Delta.deep": False, "Alpha.inSection": False, "Alpha.inNamed": False, "Alpha.ev": False,
    "Alpha.od": False, "Alpha.Point": False, "Alpha.Color": False, "Alpha.Shape": False, "Alpha.Tag": False,
    "Alpha.MyNat": False, "Alpha.secret": False, "Alpha.withOption": True, "Alpha.withOpen": False,
    "Alpha.«weird name»": False, "Alpha.plain": False, "Alpha.strTest": False, "Alpha.charTest": False,
    "Alpha.univ": True, "Alpha.instNE": True, "Alpha.loop": False, "Alpha.unsafeThing": False,
    "Alpha.one_eq'": True, "Alpha.withWhere": False, "topLevel": False, "inNoncomputable": False,
}


def test_every_name_read_is_one_lean_compiled_with_its_kind():
    read = declared_names(RICH)
    assert {item.name for item in read} == set(COMPILED)
    for item in read:
        # A theorem is read as one; an instance may be one (`instNE` is), a definition never is.
        assert COMPILED[item.name] == (item.kind == "theorem") or item.kind == "instance", item
        assert item.maybe_theorem or not COMPILED[item.name]
    # Lean named these itself or made them private: the text cannot show them.
    assert not {"Alpha.hidden", "Alpha.instFooString", "Alpha.instNonemptyPoint", "instReprPoint",
                "Alpha.withWhere.helper", "fake", "fake2", "notAName"} & {item.name for item in read}


def test_lines_are_those_of_the_names():
    lines = {item.name: item.line for item in declared_names(RICH)}
    assert lines["Alpha.one"] == 5 and lines["rootThing"] == 17 and lines["Alpha.Gamma.Delta.deep"] == 20
    assert unnamed_instances(RICH) == [13, 51, 58]  # Two anonymous instances and `deriving instance`.


def test_namespaces_nest_reopen_and_close_by_component():
    source = """namespace A
namespace B.C
def x := 1
end B.C
def y := 2
end A
namespace A
def z := 3
namespace B
def w := 4
end B
end A
def top := 5
"""
    assert names(source) == ["A.B.C.x", "A.y", "A.z", "A.B.w", "top"]


def test_sections_and_mutual_blocks_add_no_namespace():
    source = """namespace N
section S.T
def a := 1
end S.T
mutual
def b : Nat := 1
def c : Nat := 2
end
noncomputable section
def d := 4
end
def e := 5
end N
"""
    assert names(source) == ["N.a", "N.b", "N.c", "N.d", "N.e"]


def test_an_end_name_on_the_next_line_belongs_to_it_only_when_indented():
    assert names("namespace N\ndef a := 1\nend\n  N\ndef b := 2\n") == ["N.a", "b"]
    # At the line's start the next command begins: `end` closes the innermost scope only.
    assert names("namespace N\nsection\ndef a := 1\nend\ndef b := 2\nend N\n") == ["N.a", "N.b"]


def test_root_prefix_and_dotted_names():
    source = "namespace N\ndef _root_.Top.x := 1\ndef M.y := 2\ndef N.z := 3\nend N\n"
    assert names(source) == ["Top.x", "N.M.y", "N.N.z"]


def test_private_declarations_are_left_out_and_protected_ones_kept():
    source = """namespace N
private def a := 1
protected def b := 2
private theorem c : True := trivial
@[simp] private lemma d : True := trivial
private local instance : Inhabited Nat := ⟨0⟩
private instance e : Inhabited Bool := ⟨true⟩
protected noncomputable def f := 3
end N
"""
    assert names(source) == ["N.b", "N.f"]
    assert unnamed_instances(source) == []  # A private instance cannot clash.


def test_instances_with_and_without_names():
    source = """instance named : Inhabited Nat := ⟨0⟩
instance (priority := low) prioritized : Inhabited Int := ⟨0⟩
instance (priority := 100) : Inhabited Bool := ⟨true⟩
instance {α : Type} [Inhabited α] : Inhabited (List α) := ⟨[]⟩
local instance : Inhabited Char := ⟨'a'⟩
local instance localNamed : Inhabited String := ⟨""⟩
scoped instance scopedNamed : Inhabited Unit := ⟨()⟩
@[instance] def attributed : Inhabited Float := ⟨0⟩
attribute [instance] attributed
attribute [local instance 100] named
deriving instance Repr for Foo
"""
    read = declared_names(source)
    assert [item.name for item in read] == ["named", "prioritized", "localNamed", "scopedNamed", "attributed"]
    assert {item.kind for item in read} == {"instance", "definition"}
    assert unnamed_instances(source) == [3, 4, 5, 11]


def test_modifiers_attributes_and_command_prefixes_change_no_name():
    source = """@[simp, norm_cast] theorem a : True := trivial
@[reducible] noncomputable abbrev b := Nat
unsafe def c := 0
partial def d (n : Nat) : Nat := d n
nonrec theorem e : True := trivial
meta def f := 0
set_option maxRecDepth 2000 in
open Nat in
theorem g : True := trivial
/-- A doc comment naming def notThis -/
lemma h : True := trivial
irreducible_def k : Nat := 1
"""
    assert names(source) == ["a", "b", "c", "d", "e", "f", "g", "h", "k"]
    kinds = {item.name: item.kind for item in declared_names(source)}
    assert kinds["a"] == kinds["h"] == "theorem" and kinds["b"] == "definition"


def test_comments_strings_characters_and_quotations_hide_no_command():
    source = '''-- def lineComment := 1
/- def blockComment := 1 /- nested def inner := 2 -/ still -/
def text : String := "def inString := 3 \\" def escaped := 4"
def raw : String := r#"def inRaw := 5"#
def char : Char := '"'
def quoted := `(command| def inQuotation := 6)
def literal := `def
def after := 7
'''
    assert names(source) == ["text", "raw", "char", "quoted", "literal", "after"]


def test_structures_classes_and_inductives_give_their_type_name():
    source = """structure P where
  x : Nat
class C (α : Type) extends Inhabited α where
  f : α → α
class inductive CI | a
class abbrev CA (α : Type) := Inhabited α
inductive I where
  | one
  | two
"""
    assert names(source) == ["P", "C", "CI", "CA", "I"]


def test_module_files_declare_only_what_is_public():
    source = """module
public import Init
def hidden := 1
public def shown := 2
public section
def alsoShown := 3
private def stillHidden := 4
namespace Inner
def nested := 5
end Inner
end
def hiddenAgain := 6
"""
    assert names(source) == ["shown", "alsoShown", "Inner.nested"]


def test_aliases_need_their_assignment():
    source = "alias foo := bar\nalias ⟨mp, mpr⟩ := baz\ntheorem t : True := by\n  have alias := 1\n  trivial\n"
    read = declared_names(source)
    assert [item.name for item in read] == ["foo", "mp", "mpr", "t"]
    assert all(item.maybe_theorem for item in read if item.name != "t") and read[-1].kind == "theorem"


def test_unicode_and_escaped_names_are_written_as_lean_writes_them():
    source = "def α₁ := 1\ndef «x y».«z» := 2\ndef «ok» := 3\ntheorem inductionOn₂ : True := trivial\n"
    assert names(source) == ["α₁", "«x y».z", "ok", "inductionOn₂"]


def test_text_with_a_doubt_yields_nothing_more_than_lean_would_name():
    # Unterminated comment: nothing is read rather than guessing past it.
    assert names("def a := 1\n/- open\ndef b := 2\n") == []
    # An `end` with no open scope: Lean refuses the file; the reader stops there.
    assert names("def a := 1\nend\ndef b := 2\n") == ["a"]
    assert names("") == [] and unnamed_instances("") == []
