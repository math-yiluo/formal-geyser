# Library files

Read this before you write or change a Library file, and when you judge one in review. The
[worker guide](worker.md) has the rule in short; this is the whole of it.

The Library's files are its Lean files, docstrings and comments included, the
Markdown page beside each, the notes under `notes/` and the wiki pages. They are
what remains when this instance ends, read by people and by the workers of later
instances: there a worker with the same number is someone else, and a task number or
an id points to records the readers do not have. A Library file describes
mathematics and the Library, true and understandable without this instance:

- Name a module, declaration or file by itself, a result by its statement and its
  source, a dependency as one between results or files.
- State what the Library holds only as a fact you checked in it, with the
  declaration's name; when you cannot check, keep the mathematics and leave the
  state out. Of what is missing, say what the file itself does not contain ("this
  file states the theorem and does not prove it"), which stays true, not what the
  Library is waiting for ("not yet proved", "will be supplied by ...").
- Keep provenance that lasts: the source followed, an outside library and the
  commit a file was taken from, what was checked and how. A modification notice
  that a ported file's licence asks for names the change, its date and the
  Library by its name, as the notices already in the Library write it, not the
  worker: "Modified in <name of the Library>, 14 November 2026: extract ...".
- Leave out workers, reviewers, tasks, candidates and requests, by number or by
  id; the process (rounds, revisions, staging, reviews, deferrals, the Integrator,
  waits); who owns a file or was asked for what; "currently", "not yet claimed";
  and authorship by workers: no author line and no credit to a worker. TaskHub
  records who submitted each candidate and its coauthors. Credit to people and to
  published sources (the authors of papers, books, outside libraries) stays.

So `Author: Worker 1747.` goes. "Worker 36's module `Foo` proves the converse, as
agreed with Worker 385 under Task 6012" becomes "The module `Foo` proves the
converse; `Bar` proves the forward direction."

What concerns this instance has its own places: the candidate's introduction and
`data.qualifications` (for its reviewer), messages (`talk_send`), your handoff file
and journal (the next conversation of your task), private notes, the task's shared
draft and its summary, task contracts and their revisions, and the planning DAGs.
Progress records and ledgers of tasks, owners and evidence belong there, never in
`notes/`. Before copying a draft or a note into a Library file, take out what it
says of this instance. Validation refuses a candidate whose added or changed lines
in Lean and Markdown files name a worker, reviewer or task by number, an id or a
worker as author, before any Lean runs, and names each line; lines that were
already in a file you edit are not judged. Reviewers judge the rest.
