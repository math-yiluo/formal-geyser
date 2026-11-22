"""Shared capture envelope; exact Lean environment limits apply at validation."""

# A candidate snapshot holds its author's whole Library checkout, so the Library has to stay well
# inside these.
MAX_SNAPSHOT_FILES = 400_000
MAX_SNAPSHOT_BYTES = 4 * 1024 * 1024 * 1024
# The maxima before these. An environment is recorded once, at its instance's initialization, and
# every task pins it. One recorded at the maximum of its day asked for the largest snapshot there
# is, and is read as allowing the present maximum (schemas.ExecutionLimits); a lower recorded
# limit binds as written. A maximum leaves these sets when no instance holds a record at it.
FORMER_MAX_SNAPSHOT_FILES = frozenset({100_000})
FORMER_MAX_SNAPSHOT_BYTES = frozenset({1024 * 1024 * 1024})


def snapshot_bounds(max_files: int, max_bytes: int) -> tuple[int, int]:
    """Validate physical bounds, including backend-composed archive/export trees.

    The constants cover every supported Lean environment. Composite storage may
    explicitly allow more than one source tree; exact environment schemas and
    validation still enforce their own source limits.
    """
    if type(max_files) is not int or max_files < 1:
        raise ValueError("Snapshot file limit must be a positive integer")
    if type(max_bytes) is not int or max_bytes < 1:
        raise ValueError("Snapshot byte limit must be a positive integer")
    return max_files, max_bytes
