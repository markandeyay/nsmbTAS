"""Sealed attempt artifacts.

A worker seals exactly one file per attempt. The scheduler reads and hashes artifacts but
never writes, renames or deletes one, so evidence survives every recovery path.
"""
import json
import os
import uuid

from .rules import MAX_ARTIFACT, SCHEMA, Rejected, canonical, compatible, sha256


def _publish(partial, final):
    """Atomic on one volume, and never replaces an existing file."""
    if os.name == "nt":
        os.rename(partial, final)
    else:
        os.link(partial, final)
        os.unlink(partial)


def seal(lease, result):
    """Worker side: temporary file, flush, publish without overwrite.

    Attempts never share a path, so a stale worker cannot replace a newer result.
    Sealing the same bytes again is harmless; different bytes are refused.
    """
    data = canonical({"schema": SCHEMA, "job_id": lease.job_id, "request_id": lease.request_id,
                      "attempt": lease.attempt, "request_sha256": lease.request_sha256, "result": result})
    if len(data) > MAX_ARTIFACT:
        raise ValueError("artifact too large")
    final = lease.output_path
    final.parent.mkdir(parents=True, exist_ok=True)
    partial = final.with_name(f"{final.name}.{uuid.uuid4().hex}.partial")
    with open(partial, "xb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    try:
        _publish(partial, final)
    except FileExistsError:
        same = final.read_bytes() == data
        os.unlink(partial)
        if not same:
            raise Rejected("artifact_conflict") from None


def sealed_digest(path, *, job_id, attempt, request_sha256):
    """SHA-256 of the artifact at `path`, or None when there is none.

    Refuses a file that is unreadable or that is not this attempt's answer to this request.
    The content is untrusted: the read is bounded and no parse failure may escape.
    """
    try:
        with open(path, "rb") as handle:
            data = handle.read(MAX_ARTIFACT + 1)
    except FileNotFoundError:
        return None
    except OSError:
        raise Rejected("artifact_unreadable") from None
    try:
        body = json.loads(data) if len(data) <= MAX_ARTIFACT else None
        valid = (isinstance(body, dict) and compatible(body["schema"]) and body["job_id"] == job_id
                 and type(body["attempt"]) is int and body["attempt"] == attempt
                 and body["request_sha256"] == request_sha256 and "result" in body)
    except (ValueError, KeyError, RecursionError):
        valid = False
    if not valid:
        raise Rejected("artifact_invalid")
    return sha256(data)
