"""The baselines and the lock document: pure data, no files and no commands."""
from __future__ import annotations

import dataclasses

import pytest

from formal_geyser.bootstrap_pins import (
    BASELINES,
    DEFAULT_BASELINE,
    PackagePin,
    baseline_for,
    baseline_named,
    closure_sha256,
    lean_options,
    lock_document,
    package_pins,
    parse_lock,
    pinned_versions,
)

PIN = {"name": "Extra", "repository": "https://github.com/example/extra", "commit": "e" * 40, "roots": ["Extra.A"]}


def test_every_baseline_is_found_by_its_pins_and_by_its_lean_version():
    assert DEFAULT_BASELINE is BASELINES[0] and pinned_versions() == DEFAULT_BASELINE.pins()
    assert len({item.cache_key for item in BASELINES}) == len({item.lean_version for item in BASELINES}) == len(BASELINES)
    for item in BASELINES:
        assert baseline_for(item.pins()) is item
        assert baseline_named(item.lean_version) is baseline_named("v" + item.lean_version) is item
        assert baseline_named(item.lean_toolchain) is item and item.mathlib_tag == "v" + item.lean_version
    # The pins of two baselines mixed are those of none.
    mixed = {**BASELINES[0].pins(), "mathlib_commit": BASELINES[1].mathlib_commit}
    for wrong in (mixed, {}, None, {**BASELINES[0].pins(), "extra": 1}):
        with pytest.raises(ValueError, match="not a supported baseline"):
            baseline_for(wrong)
    with pytest.raises(ValueError, match="not a supported baseline"):
        baseline_named("4.0.0")


def test_a_lock_without_packages_is_exactly_the_four_pins():
    for item in BASELINES:
        assert lock_document(item) == item.pins()
        assert parse_lock(item.pins()) == (item, ())


def test_a_lock_with_packages_reads_back_as_it_was_written():
    complete = PackagePin(name="Extra", repository="https://github.com/example/extra", commit="e" * 40,
                          roots=("Extra.A", "Extra.B"), source_directory="lean/src",
                          lean_options=(("autoImplicit", False), ("maxSynthPendingDepth", 3)), source_sha256="a" * 64)
    plain = PackagePin(name="Other", repository="https://github.com/example/other", commit="f" * 40, roots=("Other",))
    document = lock_document(BASELINES[1], (complete, plain))
    assert parse_lock(document) == (BASELINES[1], (complete, plain))
    assert "source_directory" not in document["packages"][1] and "lean_options" not in document["packages"][1]
    # A repository named with or without .git is one repository.
    assert package_pins([{**PIN, "repository": PIN["repository"] + ".git"}])[0].repository == PIN["repository"]


@pytest.mark.parametrize("change", [
    {"commit": "main"}, {"commit": "e" * 39}, {"repository": "git@github.com:example/extra.git"},
    {"repository": "https://example.org/extra"}, {"roots": []}, {"roots": ["Extra.A", "Extra.A"]},
    {"roots": ["../Escape"]}, {"roots": "Extra.A"}, {"name": "mathlib"}, {"name": "has space"},
    {"source_directory": "../outside"}, {"source_directory": "/absolute"}, {"source_sha256": "abc"},
    {"lean_options": {"bad name": True}}, {"lean_options": {"x": [1]}}, {"unknown": 1},
])
def test_a_malformed_package_pin_is_refused(change):
    with pytest.raises(ValueError):
        package_pins([{**PIN, **change}])


def test_package_names_are_distinct_whatever_their_case():
    with pytest.raises(ValueError, match="distinct"):
        package_pins([PIN, {**PIN, "name": "EXTRA"}])
    assert package_pins(None) == () and package_pins([]) == ()


def test_lean_options_join_nested_tables_as_lake_does_and_are_sorted():
    assert lean_options({"pp": {"unicode": {"fun": True}}, "autoImplicit": False, "weak.linter.flexible": True,
                         "maxSynthPendingDepth": 3}) == (
        ("autoImplicit", False), ("maxSynthPendingDepth", 3), ("pp.unicode.fun", True), ("weak.linter.flexible", True))


def test_the_content_hash_binds_every_file_and_every_option():
    files = {"Extra/A.lean": b"import Extra.B\n", "Extra/B.lean": b""}
    options = (("autoImplicit", False),)
    sha = closure_sha256(files, options)
    assert sha == closure_sha256(dict(reversed(files.items())), options)
    assert sha != closure_sha256({**files, "Extra/B.lean": b"\n"}, options)
    assert sha != closure_sha256({"Extra/A.lean": files["Extra/A.lean"]}, options)
    assert sha != closure_sha256(files, ()) != closure_sha256(files, (("autoImplicit", True),))


def test_a_vendored_package_names_its_options_and_its_hash_and_the_lock_says_so():
    vendored = PackagePin(name="Extra", repository="https://github.com/example/extra", commit="e" * 40,
                          roots=("Extra.A",), lean_options=(("autoImplicit", False),), source_sha256="a" * 64,
                          vendored=True)
    document = lock_document(BASELINES[1], (vendored,))
    assert document["packages"][0]["vendored"] is True and parse_lock(document) == (BASELINES[1], (vendored,))
    # The entry of a fetched package is what it was before a package could be vendored.
    fetched = dataclasses.replace(vendored, vendored=False)
    assert "vendored" not in fetched.document()
    assert package_pins([{**fetched.document(), "vendored": False}]) == (fetched,)
    for missing in ("lean_options", "source_sha256"):
        with pytest.raises(ValueError, match="vendored package names"):
            package_pins([{key: value for key, value in vendored.document().items() if key != missing}])
    with pytest.raises(ValueError, match="true or false"):
        package_pins([{**vendored.document(), "vendored": "yes"}])
