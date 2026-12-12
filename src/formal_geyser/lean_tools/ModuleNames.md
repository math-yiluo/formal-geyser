# Module names

This helper reads the names that compiled modules declare, each module by itself from its
compiled output (`readModuleDataParts`, the most private part), as the kernel replay reads it:
nothing is imported, so modules that clash do not stop the reading. The request names the
project's modules and the dependency modules (the toolchain's libraries and the registered
ones). For each project module it writes the names that are not internal, theorems apart, and,
when asked, the same for each dependency module.

It also reports every name that two of the requested modules declare and that Lean's import
would refuse, with every module that declares it. Lean's `finalizeImport` accepts a name twice
only when one declaration subsumes the other (`subsumesInfo`): the same theorem, with the same
type, universe parameters and mutual block, or a theorem and the safe axiom it was exported as.
So two modules that generate one equational theorem on demand (`f.eq_1`) do not clash, while two
instances that Lean named alike (`instFooBool`) do.

A module's compiled data is freed as soon as its names are copied out of it, so the helper holds
one module's memory mappings at a time; a Library of some 40,000 modules with its dependencies
would otherwise pass the system's limit on mappings for one process. A declaration is therefore
compared by a signature: its kind and the hashes of its type, universe parameters and mutual
block. Two axioms of one name are taken to clash (Lean accepts them only when their type is a
proposition; project sources declare no axioms). Internal names (`_private`, compiler
auxiliaries, hygienic names) are left out: each holds its module's name or a name its module
declares, which clashes first. The result is JSON lines ending with a line that gives the
protocol, the verdict and the counts; a result without that line is incomplete.
