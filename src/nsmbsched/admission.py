"""Admission policy: a pure function of one job and one snapshot of scheduler state.

No clock, database or host call happens here. Every refusal has a stable reason, so a
caller can show why a job is waiting. Routing and scoring belong here in later stages.
"""
from dataclasses import dataclass

from .rules import overlaps


@dataclass(frozen=True)
class Snapshot:
    now_ms: int
    host_ok: bool           # free disk and RAM cover the reserves; unknown counts as False
    max_local: int
    child_cap: int          # helper attempts allowed across every provider
    delegation_owner: str   # the one lead that may add helpers
    open_specs: tuple       # jobs whose current attempt may still be running
    held_scopes: tuple      # write scopes of open attempts and of results awaiting review
    windows: dict           # provider -> capacity observations
    holds: dict             # provider -> suspensions


def wait_reason(spec, dependency_statuses, snap):
    """None when the job may be leased now, otherwise why it must wait."""
    if any(status in ("rejected", "cancelled") for status in dependency_statuses):
        return "dependency_failed"
    if any(status != "accepted" for status in dependency_statuses):
        return "dependency_unmet"
    if any(overlaps(mine, held) for mine in spec["scopes"] for held in snap.held_scopes):
        return "scope_conflict"
    if not snap.host_ok:
        return "host_resources"
    if spec["kind"] == "local":
        running = sum(other["kind"] == "local" for other in snap.open_specs)
        return "worker_limit" if running >= snap.max_local else None
    return _provider_wait_reason(spec, snap)


def _provider_wait_reason(spec, snap):
    provider, fresh_after = spec["provider"], 0
    for hold in snap.holds.get(provider, ()):
        if hold["until_ms"] is None or snap.now_ms < hold["until_ms"]:
            return f"provider_suspended:{hold['reason']}"
        fresh_after = max(fresh_after, hold["until_ms"])
    mine = [other for other in snap.open_specs if other["provider"] == provider]
    if spec["lead"] is None:
        if any(other["lead"] is None for other in mine):
            return "provider_busy"  # one top-level job in flight per provider
    else:
        if spec["lead"] != snap.delegation_owner:
            return "not_delegation_owner"
        if sum(other["lead"] is not None for other in snap.open_specs) >= snap.child_cap:
            return "no_child_slot"
    windows = snap.windows.get(provider, ())
    if not windows:
        return "capacity_unknown"
    for window in windows:  # every overlapping window must pass
        # After exhaustion only a status observed at or after the reset counts.
        if snap.now_ms >= window["expires_ms"] or window["observed_ms"] < fresh_after:
            return "capacity_stale"
        if window["billing"] != "included":
            return "billing_not_included"
        if window["observed"] is None:
            return "capacity_unknown"
        unit = window["unit"]
        if unit not in spec["estimate"]:
            return "unit_mismatch"
        committed = sum(other["estimate"].get(unit, 0) for other in mine)
        if window["observed"] - window["spent"] - committed - window["reserve"] < spec["estimate"][unit]:
            return "budget_exceeded"
    return None
