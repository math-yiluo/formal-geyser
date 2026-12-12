"""Child-process library check for tooling.validate_libraries_isolated.

Reads one JSON request on stdin and writes one JSON result on stdout. Its hashing
threads hold this process's GIL, never the coordination service's.

A request names the blob store and `libraries`: for each a location, its manifest and, if its
caller has one, a reuse digest. The result's `libraries` answers them in their order, each as
registry.check_library finds it, so one library that fails or cannot be checked leaves the
others their answers. One process checks all the libraries of an environment.

A request that names one library at its top level is answered there: a service
started from code that sends such requests starts this file from the disk until it is restarted.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from formal_geyser.coordination.storage import BlobStore
from formal_geyser.registry import RegistryError, check_library

# As tooling._run_library_check words a child that did not answer.
INCOMPLETE = "The library integrity check did not complete: "


def answer(blobs: BlobStore, library: dict) -> dict:
    """One library's check. A refusal is the check's finding; any other error, such as a
    manifest missing from the blob store, is a check that did not complete."""
    try:
        root, seen, rehashed = check_library(blobs, library["location"], library["manifest_sha256"],
                                             reuse_digest=library.get("reuse_digest"))
    except RegistryError as error:
        return {"ok": False, "error": str(error)}
    except Exception as error:
        return {"ok": False, "error": f"{INCOMPLETE}{type(error).__name__}: {error}"}
    return {"ok": True, "root": str(root), "digest": seen, "rehashed": rehashed}


def main() -> int:
    request = json.loads(sys.stdin.buffer.read())
    blobs = BlobStore(Path(request["blobs"]))
    if "libraries" in request:
        result = {"pid": os.getpid(), "libraries": [answer(blobs, library) for library in request["libraries"]]}
    else:
        result = {**answer(blobs, request), "pid": os.getpid()}
    sys.stdout.write(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
