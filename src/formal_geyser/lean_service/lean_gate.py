"""Stands in for `lean` in a Lake build whose compiles run by permit (permits.py).

Lake starts it wherever it would start the compiler. A module compile announces itself in the
build's request directory, waits for the Lean service's grant, and then becomes the compiler, with
as many threads as the grant gives it; any other invocation becomes the compiler at once.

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


def is_compile(arguments):
    """Whether Lake asks for a module to be compiled: a source file and an output for it."""
    return "-o" in arguments and any(item.endswith(".lean") and not item.startswith("-") for item in arguments)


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
    """Wait for the grant; the threads it gives, or None once the service has gone silent."""
    path, alive = os.path.join(directory, identifier), os.path.join(directory, ALIVE)
    delay, checked = POLL_SECONDS[0], time.monotonic()
    while True:
        try:
            with open(path, encoding="ascii") as stream:
                text = stream.read()
            if text.endswith("\n"):
                return max(1, int(text))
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
    requests, grants = os.environ.get(REQUESTS), os.environ.get(GRANTS)
    if requests and grants and is_compile(arguments):
        identifier = request(requests, arguments)
        threads = granted(grants, identifier) if identifier is not None else None
        if threads is not None:
            os.environ["LEAN_NUM_THREADS"] = str(threads)
    os.execv(lean, [lean, *arguments])
    return 127  # Not reached: execv replaces this process or raises.


if __name__ == "__main__":
    sys.exit(main(sys.argv))
