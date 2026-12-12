"""Stands in for `lean` in a Lake build whose compiles run by permit (permits.py), or that takes
compiled outputs from an earlier build (lake_adopt.py).

Lake starts it wherever it would start the compiler. A module compile announces itself in the
build's request directory, waits for the Lean service's grant, and then becomes the compiler, with
as many threads as the grant gives it; any other invocation becomes the compiler at once. In a
build without permits a compile becomes the compiler at once too.

    python -I -S lean_gate.py /path/to/the/real/lean ARGUMENT...

It runs inside the sandbox, once for every compile, so it uses the standard library only and is
never imported by the service: permits.py copies it beside the stand-in toolchain it makes.

- The request is a file `<id>.json` in the directory `FORMAL_GEYSER_PERMIT_REQUESTS` names, which
  the build may write. This process holds an exclusive lock on it and the compiler inherits the
  lock, so the service sees the compile end, however it ends, as the lock coming free.
- The grant is a file `<id>` in the directory `FORMAL_GEYSER_PERMIT_GRANTS` names, which the build
  can only read: the number of threads, and a line end once it is complete.
- The service touches `alive` in that directory while it serves the build. If the file is missing or
  has not been touched for SILENT_SECONDS, nobody will grant anything, and the compile runs as it
  would in a build without permits rather than waiting for ever.
- A grant of no thread (REFUSED) is a refusal: the service is ending the build after another
  module's error (permits.py), and this compile ends with ENDING on its standard error and
  REFUSED_CODE, compiling nothing and writing nothing. Lake takes the module for failed, starts
  nothing behind it, and ends once the compiles that run have ended.

A build may also take compiled outputs from an earlier build (lake_adopt.py). The directory
`FORMAL_GEYSER_ADOPT` names, which the build can only read, then holds an approval for each module
whose outputs may be taken: `<module path>.json`, naming where the earlier build has each of them.
For such a module nothing is compiled and no permit is asked: the outputs are put where Lake asked
for them, the setup file Lake wrote for the compile is removed, and the gate ends as a compiler
that had nothing to say. A module without an approval, or whose outputs cannot all be put in
place, is compiled.
"""
import fcntl
import json
import os
import sys
import time

REQUESTS, GRANTS = "FORMAL_GEYSER_PERMIT_REQUESTS", "FORMAL_GEYSER_PERMIT_GRANTS"
ALIVE = "alive"
SILENT_SECONDS = 180.0
ALIVE_CHECK_SECONDS = 10.0
POLL_SECONDS = (0.02, 0.2)  # The first wait for the grant, and the longest.
REQUEST_BYTES = 65536  # The service reads no request that is larger (permits.REQUEST_BYTES).
ADOPT = "FORMAL_GEYSER_ADOPT"  # As lake_adopt.ADOPT.
REFUSED = 0  # As permits.REFUSED.
REFUSED_CODE = 75  # What a refused compile ends with: not Lean's 1 for a module with errors.
ENDING = "not compiled: the build was ended after an error in another module"
BUILT = "/.lake/build/lib/lean/"  # Where a build has its modules' compiled files.
BESIDE = ("olean.server", "olean.private", "ir", "ir.sig")  # Written beside the .olean, under its name.


def is_compile(arguments):
    """Whether Lake asks for a module to be compiled: a source file and an output for it."""
    return "-o" in arguments and any(item.endswith(".lean") and not item.startswith("-") for item in arguments)


def following(arguments, flag):
    """The argument after `flag`, or None."""
    try:
        return arguments[arguments.index(flag) + 1]
    except (ValueError, IndexError):
        return None


def adopted(directory, arguments):
    """Put an earlier build's outputs of this compile's module where Lake asked for them, if
    `directory` holds an approval of the module (lake_adopt.approve). False: nothing is left
    written, and the module is to be compiled."""
    olean, ilean, c = following(arguments, "-o"), following(arguments, "-i"), following(arguments, "-c")
    if not olean or not olean.endswith(".olean") or "-b" in arguments:
        return False
    plain = olean.replace(os.sep, "/")
    start = plain.rfind(BUILT)
    if start < 0:
        return False
    names = plain[start + len(BUILT):-len(".olean")].split("/")
    if any(name in ("", ".", "..") for name in names):
        return False
    try:
        with open(os.path.join(directory, *names) + ".json", encoding="utf-8") as stream:
            files = json.load(stream)["files"]
    except (OSError, ValueError, KeyError, TypeError):
        return False
    base = olean[:-len(".olean")]
    targets = {"olean": olean, "ilean": ilean, "c": c}
    targets.update((part, base + "." + part) for part in BESIDE)
    # Exactly what Lake asked this compile for: an approval that lacks one of them, or has one Lake
    # did not ask for, is of a compile unlike this one.
    if (not isinstance(files, dict) or any(targets.get(part) is None for part in files)
            or any(part not in files for part in ("olean", "ilean", "c") if targets[part] is not None)
            or "olean" not in files):
        return False
    import shutil

    written = []
    try:
        for index, (part, origin) in enumerate(sorted(files.items())):
            target = targets[part]
            folder = os.path.dirname(target) or "."
            os.makedirs(folder, exist_ok=True)
            # Under a name no reader of the build's outputs takes for one of them.
            temporary = os.path.join(folder, ".taking-%d-%d" % (os.getpid(), index))
            written.append(temporary)
            shutil.copyfile(origin, temporary)
            os.replace(temporary, target)
            written[-1] = target
    except (OSError, TypeError, ValueError):
        for path in written:
            try:
                os.unlink(path)
            except OSError:
                pass
        return False
    setup = following(arguments, "--setup")
    if setup:
        try:
            os.unlink(setup)  # Megabytes for a module deep in a large project; Lake reads it no more.
        except OSError:
            pass
    return True


def request(directory, arguments):
    """Announce this compile; its identifier, or None if the request could not be written, or
    is more than the service reads: the compile then runs without a permit."""
    identifier = "%d-%s" % (os.getpid(), os.urandom(8).hex())
    body = json.dumps({"id": identifier, "pid": os.getpid(), "arguments": arguments}).encode("utf-8")
    if len(body) > REQUEST_BYTES:
        return None
    temporary = os.path.join(directory, identifier + ".tmp")
    try:
        handle = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    except OSError:
        return None
    try:
        # Locked before the service can see it, and for as long as this process or the compiler it
        # becomes holds the file open.
        fcntl.flock(handle, fcntl.LOCK_EX)
        os.write(handle, body)
        os.rename(temporary, os.path.join(directory, identifier + ".json"))
        os.set_inheritable(handle, True)
    except OSError:
        os.close(handle)
        try:
            os.unlink(temporary)
        except OSError:
            pass
        return None
    return identifier


def granted(directory, identifier):
    """Wait for the grant; the threads it gives, REFUSED for a refusal, or None once the service
    has gone silent."""
    path, alive = os.path.join(directory, identifier), os.path.join(directory, ALIVE)
    delay, checked = POLL_SECONDS[0], time.monotonic()
    while True:
        try:
            with open(path, encoding="ascii") as stream:
                text = stream.read()
            if text.endswith("\n"):
                threads = int(text)
                return REFUSED if threads == REFUSED else max(1, threads)
        except (OSError, ValueError):
            pass
        now = time.monotonic()
        if now - checked >= ALIVE_CHECK_SECONDS:
            checked = now
            try:
                if time.time() - os.stat(alive).st_mtime > SILENT_SECONDS:
                    return None
            except OSError:
                return None
        time.sleep(delay)
        delay = min(POLL_SECONDS[1], delay * 1.5)


def main(argv):
    if len(argv) < 2:
        sys.stderr.write("usage: lean_gate.py LEAN [ARGUMENT...]\n")
        return 2
    lean, arguments = argv[1], argv[2:]
    approvals = os.environ.get(ADOPT)
    if approvals and is_compile(arguments) and adopted(approvals, arguments):
        return 0
    requests, grants = os.environ.get(REQUESTS), os.environ.get(GRANTS)
    if requests and grants and is_compile(arguments):
        identifier = request(requests, arguments)
        threads = granted(grants, identifier) if identifier is not None else None
        if threads == REFUSED:
            sys.stderr.write(ENDING + "\n")
            return REFUSED_CODE
        if threads is not None:
            os.environ["LEAN_NUM_THREADS"] = str(threads)
    os.execv(lean, [lean, *arguments])
    return 127  # Not reached: execv replaces this process or raises.


if __name__ == "__main__":
    sys.exit(main(sys.argv))
