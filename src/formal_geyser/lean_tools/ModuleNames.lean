/-
The names compiled modules declare, and the names two of them declare (protocol
task-based-lean-names@1).

Each requested module is read by itself with `readModuleDataParts`, as the kernel replay
reads it: nothing is imported, so modules that clash do not stop the reading. The request
names the project's modules and the dependency modules (the toolchain's and the registered
libraries'). A name is reported as a clash when two of these modules declare it and Lean's
import would refuse it: `finalizeImport` (Lean/Environment.lean) accepts one name twice only
when one declaration subsumes the other (`subsumesInfo`): the same theorem, or a theorem and
the axiom it was exported as. Equational theorems that two modules generate on demand for one
definition are such theorems.

A module's compiled data is freed once its names are read, so the reading holds one module's
mappings at a time: a Library of 40,000 modules and its dependencies would otherwise pass the
system's limit of memory mappings for one process. What a name's declaration is kept as is
therefore a signature (`Signature`): its kind and the hashes of its type, universe parameters
and mutual block, which stand for their equality. Internal names (`_private`, compiler
auxiliaries, hygienic names) are left out: each includes its module's name or a name that its
module declares, which clashes first.

The output is JSON lines: one per project module (its names that are not internal, theorems
apart), one per dependency module when `list_dependencies` is true, one per clashing name with
every module that declares it, and a last line with the verdict and the counts. A result
without that last line is incomplete.
-/
import Lean.CoreM

open Lean

/-- All data parts of a compiled module: exported, server and private. -/
unsafe def moduleParts (module : Name) : IO (Array (ModuleData × CompactedRegion)) := do
  let mFile ← findOLean module
  unless (← mFile.pathExists) do
    throw <| IO.userError s!"object file '{mFile}' of module {module} does not exist"
  let mut fnames := #[mFile]
  let sFile := OLeanLevel.server.adjustFileName mFile
  if (← sFile.pathExists) then
    fnames := fnames.push sFile
    let pFile := OLeanLevel.private.adjustFileName mFile
    if (← pFile.pathExists) then
      fnames := fnames.push pFile
  readModuleDataParts fnames

/-- What `subsumes` needs of a declaration, without the module's compiled data. -/
structure Signature where
  /-- 0 a theorem, 1 a safe axiom, 2 an unsafe axiom, 3 anything else. -/
  kind : UInt8
  type : UInt64
  levels : UInt64
  /-- A theorem's mutual block, and whether it is the theorem alone. -/
  block : UInt64
  alone : Bool

def signature (info : ConstantInfo) : Signature :=
  let common := (info.type.hash, hash info.levelParams)
  match info with
  | .thmInfo value => ⟨0, common.1, common.2, hash value.all, value.all == [value.name]⟩
  | .axiomInfo value => ⟨if value.isUnsafe then 2 else 1, common.1, common.2, 0, false⟩
  | _ => ⟨3, common.1, common.2, 0, false⟩

/-- Whether a declaration with signature `a` stands for one with `b` of the same name in one
environment, as Lean's import decides (`subsumesInfo`): the same theorem, or a theorem and the
safe axiom it was exported as. Two axioms are taken to clash: Lean accepts them only when their
type is a proposition, which the signature does not show, and project sources declare none. -/
def subsumes (a b : Signature) : Bool :=
  a.type == b.type && a.levels == b.levels &&
    match a.kind, b.kind with
    | 0, 0 => a.block == b.block
    | 0, 1 => a.alone
    | _, _ => false

/-- A copy of `s` that the module's compiled data does not hold, which is freed after reading. -/
def fresh (s : String) : String := String.fromUTF8! s.toUTF8

/-- A module's names that are not internal, each with its signature and whether it is a theorem,
all copied out of its compiled data, and the regions that hold that data. Nothing returned
refers to the regions, and every reference this function took to them ends when it returns, so
the caller may free them. -/
unsafe def readNames (module : Name) : IO (Array (String × Signature × Bool) × Array CompactedRegion) := do
  let parts ← moduleParts module
  let regions := parts.map (·.2)
  -- The last ("most private") part subsumes the earlier ones.
  let some (data, _) := parts.back? | throw <| IO.userError s!"failed to read module data of {module}"
  let mut found := #[]
  for name in data.constNames, info in data.constants do
    unless name.isInternal do
      found := found.push (fresh name.toString, signature info, info.isTheorem)
  return (found, regions)

unsafe def main (args : List String) : IO UInt32 := do
  let [sysroot, requestFile, outputFile] := args
    | IO.eprintln "Usage: ModuleNames.lean SYSROOT REQUEST OUTPUT"; return 2
  let request ← try
      initSearchPath sysroot
      let request ← IO.ofExcept (Json.parse (← IO.FS.readFile requestFile))
      let modules ← IO.ofExcept (request.getObjValAs? (Array String) "modules")
      let dependencies ← IO.ofExcept (request.getObjValAs? (Array String) "dependencies")
      let listDependencies := (request.getObjValAs? Bool "list_dependencies").toOption.getD false
      pure (Except.ok (modules.map String.toName, dependencies.map String.toName, listDependencies))
    catch error =>
      pure (Except.error error.toString)
  let (modules, dependencies, listDependencies) ← match request with
    | .ok value => pure value
    | .error message => IO.eprintln s!"Environment unavailable: {message}"; return 3
  let all := dependencies ++ modules
  let out ← IO.FS.Handle.mk outputFile .write
  -- Each name read, with the signature that stands for it and the module it came from; every
  -- module that declares a name more than one module declares; the names import would refuse.
  let mut first : Std.HashMap String (Signature × Nat) := {}
  let mut declarers : Std.HashMap String (Array Nat) := {}
  let mut clashes : Array String := #[]
  let mut clashing : Std.HashSet String := {}
  let mut names := 0
  try
    for index in [0:all.size] do
      let module := all[index]!
      let (found, regions) ← readNames module
      -- Nothing read refers to the module's compiled data: free it, so that one module's
      -- mappings are held at a time.
      for region in regions do
        region.free
      let project := index ≥ dependencies.size
      let mut theorems : Array String := #[]
      let mut others : Array String := #[]
      for (key, current, isTheorem) in found do
        if isTheorem then theorems := theorems.push key else others := others.push key
        match first[key]? with
        | none => first := first.insert key (current, index)
        | some (previous, origin) =>
          declarers := declarers.insert key ((declarers.getD key #[origin]).push index)
          if subsumes current previous then
            first := first.insert key (current, index)
          else if !subsumes previous current && !clashing.contains key then
            clashing := clashing.insert key
            clashes := clashes.push key
      if project then
        names := names + theorems.size + others.size
      if project || listDependencies then
        out.putStrLn (Json.mkObj [(if project then "module" else "dependency", toJson module.toString),
          ("theorems", toJson theorems), ("others", toJson others)]).compress
  catch error =>
    IO.eprintln s!"Environment unavailable: {error}"
    return 3
  for name in clashes do
    let found := (declarers.getD name #[]).map fun index => toJson (all[index]!).toString
    out.putStrLn (Json.mkObj [("clash", toJson name), ("modules", Json.arr found)]).compress
  out.putStrLn (Json.mkObj [("protocol", toJson "task-based-lean-names@1"), ("verdict", toJson "read"),
    ("modules", toJson modules.size), ("dependencies", toJson dependencies.size),
    ("names", toJson names), ("clashes", toJson clashes.size)]).compress
  out.flush
  return 0
