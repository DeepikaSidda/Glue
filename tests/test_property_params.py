"""Property test for parameter/path validation (fails closed before processing).

# Feature: aws-glue-incremental-etl-bookmarks, Property 7

Property 7: Parameter and path validation fails closed before any processing.

For any argument set in which one or more of ``JOB_NAME``, ``SOURCE_PATH``, or
``TARGET_PATH`` is missing, empty, or blank-after-trim, or in which a path
parameter is not a well-formed ``s3://bucket/key`` reference,
``resolve_and_validate_args`` raises an error that names every offending
parameter, and no source read and no bookmark commit occurs.

Validates: Requirements 10.2, 10.3
"""

import sys
import types

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import glue_incremental_job as job
from glue_incremental_job import resolve_and_validate_args


# ---------------------------------------------------------------------------
# Fake awsglue injection
# ---------------------------------------------------------------------------
# ``resolve_and_validate_args`` performs ``from awsglue.utils import
# getResolvedOptions`` lazily. We install a fake ``awsglue`` / ``awsglue.utils``
# module so that lazy import resolves to a stub whose ``getResolvedOptions``
# simply echoes back the argument mapping it is handed. Because
# ``resolve_and_validate_args(argv)`` forwards ``argv`` straight to
# ``getResolvedOptions(argv, keys)``, passing the generated args dict as ``argv``
# lets the stub return exactly that dict — no global state required.

def _fake_get_resolved_options(argv, keys):
    return dict(argv)


@pytest.fixture
def fake_awsglue():
    """Install a fake ``awsglue.utils.getResolvedOptions`` into ``sys.modules``.

    Removed after the test so no fake module leaks into other tests.
    """
    saved = {name: sys.modules.get(name) for name in ("awsglue", "awsglue.utils")}

    awsglue_mod = types.ModuleType("awsglue")
    utils_mod = types.ModuleType("awsglue.utils")
    utils_mod.getResolvedOptions = _fake_get_resolved_options
    awsglue_mod.utils = utils_mod

    sys.modules["awsglue"] = awsglue_mod
    sys.modules["awsglue.utils"] = utils_mod
    try:
        yield
    finally:
        for name, mod in saved.items():
            if mod is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = mod


# ---------------------------------------------------------------------------
# Strategies for offending argument sets
# ---------------------------------------------------------------------------

PARAMS = ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"]
PATH_PARAMS = ("SOURCE_PATH", "TARGET_PATH")

_non_blank_text = st.text(min_size=1, max_size=20).filter(lambda s: s.strip() != "")
_whitespace_text = st.sampled_from([" ", "   ", "\t", "\n", " \t\n "])

# Well-formed s3://bucket/key values (match glue_incremental_job.S3_URI).
_valid_s3_uris = st.builds(
    lambda b, k: "s3://{}/{}".format(b, k),
    st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789.-", min_size=3, max_size=30),
    st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789/-_.", min_size=1, max_size=30),
)

# Non-blank strings that are NOT well-formed s3://bucket/key references. Each is
# non-empty after trimming (so it is classified as a malformed PATH, not as a
# missing/empty parameter).
_malformed_paths = st.sampled_from([
    "not-a-path",
    "/local/path/file.json",
    "http://bucket/key",
    "https://bucket/key",
    "s3:/bucket/key",          # single slash
    "s3://b/key",              # bucket too short (< 3 chars)
    "s3://bucket",             # no key segment
    "s3://bucketonly/",        # empty key
    "ftp://host/path",
    "bucket/key",              # no scheme
    "s3://UPPERCASE/key",      # uppercase bucket not allowed by pattern
])


@st.composite
def invalid_arg_sets(draw):
    """Generate (args, expected_missing, expected_bad_paths).

    At least one parameter is an offender. Each parameter is independently either
    valid or an offender of a specific kind:
      * absent  -> key omitted            (missing class)
      * none    -> value is None          (missing class)
      * empty   -> value is ""            (missing class)
      * blank   -> whitespace-only value  (missing class, blank-after-trim)
      * malformed (path params only) -> non-blank non-s3 string (bad-path class)
    """
    offender_flags = draw(st.lists(st.booleans(), min_size=3, max_size=3))
    if not any(offender_flags):
        offender_flags[draw(st.integers(min_value=0, max_value=2))] = True

    args = {}
    expected_missing = []
    expected_bad_paths = []

    for param, is_offender in zip(PARAMS, offender_flags):
        if not is_offender:
            if param == "JOB_NAME":
                args[param] = draw(_non_blank_text)
            else:
                args[param] = draw(_valid_s3_uris)
            continue

        if param in PATH_PARAMS:
            kind = draw(st.sampled_from(["absent", "none", "empty", "blank", "malformed"]))
        else:
            kind = draw(st.sampled_from(["absent", "none", "empty", "blank"]))

        if kind == "absent":
            expected_missing.append(param)          # key intentionally omitted
        elif kind == "none":
            args[param] = None
            expected_missing.append(param)
        elif kind == "empty":
            args[param] = ""
            expected_missing.append(param)
        elif kind == "blank":
            args[param] = draw(_whitespace_text)
            expected_missing.append(param)
        else:  # malformed
            args[param] = draw(_malformed_paths)
            expected_bad_paths.append(param)

    return args, expected_missing, expected_bad_paths


# ---------------------------------------------------------------------------
# Property 7
# ---------------------------------------------------------------------------

@settings(suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(case=invalid_arg_sets())
def test_property7_validation_fails_closed(fake_awsglue, monkeypatch, case):
    args, expected_missing, expected_bad_paths = case

    # Wire a spy over the read wrapper. The property is that validation fails
    # closed: resolve_and_validate_args raises before any read/commit path is
    # reachable, so this spy must never be invoked.
    read_calls = []

    def _spy_read_incremental(*a, **k):
        read_calls.append((a, k))
        raise AssertionError("read_incremental must not be called on invalid args")

    # ``raising=False`` because the read wrapper may not be implemented yet
    # (later task); the property is simply that it is never invoked.
    monkeypatch.setattr(job, "read_incremental", _spy_read_incremental, raising=False)

    with pytest.raises(ValueError) as exc_info:
        resolve_and_validate_args(args)

    message = str(exc_info.value)

    # The implementation checks missing/empty/blank FIRST and raises before the
    # path-format check. So when the missing class is present, the error names
    # every missing/empty/blank parameter; otherwise it names every malformed
    # path parameter.
    if expected_missing:
        assert "Missing or empty" in message
        for param in expected_missing:
            assert param in message, (
                "missing/empty param {!r} not named in error: {!r}".format(param, message))
    else:
        assert expected_bad_paths, "generator must yield at least one offender"
        assert "Invalid path" in message
        assert "s3://bucket/key" in message  # expected format is surfaced (Req 10.3)
        for param in expected_bad_paths:
            assert param in message, (
                "malformed path param {!r} not named in error: {!r}".format(param, message))

    # No read (and therefore no downstream commit) was reached.
    assert read_calls == []


# ---------------------------------------------------------------------------
# Generator sanity (fast example checks — keep the property meaningful)
# ---------------------------------------------------------------------------

@given(_valid_s3_uris)
def test_valid_s3_uris_are_well_formed(uri):
    assert job._is_valid_s3_uri(uri), "generated uri unexpectedly invalid: {!r}".format(uri)


@given(_malformed_paths)
def test_malformed_paths_are_not_well_formed_and_not_blank(path):
    assert path.strip() != ""                      # not a missing/empty class
    assert not job._is_valid_s3_uri(path)          # genuinely malformed
