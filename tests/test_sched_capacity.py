"""Fake capacity, exhausted providers and the shared child-slot ledger. No real helpers."""
import unittest

from sched_support import HOUR, MINUTE, SchedCase
from src.nsmbsched.artifacts import seal
from src.nsmbsched.fakes import FakeCLI, run_fake_cli, run_fake_worker


class CliCase(SchedCase):
    def observe(self, scheduler, provider="claude", remaining=10_000, **options):
        options.setdefault("billing", "included")
        options.setdefault("ttl_ms", 24 * HOUR)
        window = options.pop("window", "five_hour")
        unit = options.pop("unit", "tokens")
        scheduler.observe(provider, window, unit, remaining, **options)

    def submit(self, scheduler, name, provider="claude", tokens=800, **options):
        return scheduler.submit(name, {}, kind="cli", provider=provider,
                                estimate={"tokens": tokens}, **options)

    def reason(self, scheduler, job_id):
        self.assertIsNone(scheduler.lease("cli", kinds=("cli",)))
        return self.job(scheduler, job_id)["reason"]

    def window(self, scheduler, name="five_hour"):
        return next(w for w in scheduler.status()["windows"] if w["name"] == name)


class BudgetTests(CliCase):
    def test_unknown_capacity_blocks_cli_but_not_local_work(self):
        scheduler = self.open()
        model = self.submit(scheduler, "req-model")
        scheduler.submit("req-local", {})
        self.assertEqual(self.reason(scheduler, model), "capacity_unknown")
        self.assertEqual(run_fake_worker(scheduler)[1], "committed")
        self.observe(scheduler, remaining=None)
        self.assertEqual(self.reason(scheduler, model), "capacity_unknown")

    def test_budget_block_respects_the_reserve(self):
        scheduler = self.open()
        job_id = self.submit(scheduler, "req-big", tokens=800)
        self.observe(scheduler, remaining=1_000, reserve=500)
        cli = FakeCLI({"req-big": [{"ok": {}}]})
        self.assertIsNone(run_fake_cli(scheduler, cli))
        self.assertEqual((cli.calls, self.job(scheduler, job_id)["reason"]), ([], "budget_exceeded"))
        self.observe(scheduler, remaining=1_299, reserve=500)
        self.assertIsNone(run_fake_cli(scheduler, cli), "one unit short")
        self.observe(scheduler, remaining=1_300, reserve=500)
        self.assertEqual(run_fake_cli(scheduler, cli)[1], "committed")

    def test_stale_chargeable_and_mismatched_observations_block(self):
        cases = [
            ("capacity_stale", {"ttl_ms": 0}),
            ("billing_not_included", {"billing": "chargeable"}),
            ("billing_not_included", {"billing": "unknown"}),
            ("unit_mismatch", {"unit": "percent"}),
        ]
        scheduler = self.open()
        job_id = self.submit(scheduler, "req-a")
        for expected, options in cases:
            with self.subTest(expected, **options):
                self.observe(scheduler, **options)
                self.assertEqual(self.reason(scheduler, job_id), expected)
        self.observe(scheduler, ttl_ms=HOUR)
        self.clock.advance(HOUR)
        self.assertEqual(self.reason(scheduler, job_id), "capacity_stale", "observations expire")

    def test_every_overlapping_window_must_pass(self):
        scheduler = self.open()
        job_id = self.submit(scheduler, "req-a")
        self.observe(scheduler, window="five_hour", remaining=10_000)
        self.observe(scheduler, window="weekly", remaining=100)
        self.assertEqual(self.reason(scheduler, job_id), "budget_exceeded")

    def test_an_attempt_is_charged_once_and_the_observation_is_never_rewritten(self):
        scheduler = self.open()
        self.submit(scheduler, "req-a")
        second = self.submit(scheduler, "req-b")
        self.observe(scheduler, remaining=1_500, source="owner")
        lease = scheduler.lease("cli", kinds=("cli",))
        window = self.window(scheduler)
        self.assertEqual((window["observed"], window["spent"], window["committed"], window["available"]),
                         (1_500, 0, 800, 700))
        seal(lease, {})
        self.assertEqual(scheduler.complete(lease), "committed")
        self.assertEqual(scheduler.complete(lease), "duplicate")  # must not charge again
        window = self.window(scheduler)
        self.assertEqual((window["observed"], window["spent"], window["committed"], window["available"]),
                         (1_500, 800, 0, 700))
        self.assertEqual(window["source"], "owner")
        self.assertEqual(self.reason(scheduler, second), "budget_exceeded")
        self.observe(scheduler, remaining=900)  # a new observation supersedes the running tally
        self.assertEqual(self.window(scheduler)["spent"], 0)

    def test_reported_usage_replaces_the_estimate(self):
        scheduler = self.open()
        self.submit(scheduler, "req-a")
        self.observe(scheduler, remaining=1_500)
        run_fake_cli(scheduler, FakeCLI({"req-a": [{"ok": {}, "used": {"tokens": 100}}]}))
        self.assertEqual(self.window(scheduler)["spent"], 100)

    def test_failed_and_released_attempts_are_charged_too(self):
        scheduler = self.open()
        self.submit(scheduler, "req-a")
        self.observe(scheduler, remaining=10_000)
        run_fake_cli(scheduler, FakeCLI({"req-a": [{"fail": "transient"}]}))
        self.assertEqual(self.window(scheduler)["spent"], 800, "unreported usage costs the estimate")
        self.clock.advance(MINUTE)
        scheduler.release(scheduler.lease("cli", kinds=("cli",)), used={"tokens": 5})
        self.assertEqual(self.window(scheduler)["spent"], 805)

    def test_one_top_level_job_per_provider(self):
        scheduler = self.open()
        self.submit(scheduler, "req-a")
        second = self.submit(scheduler, "req-b")
        other = self.submit(scheduler, "req-c", provider="codex")
        self.observe(scheduler)
        self.observe(scheduler, "codex")
        self.assertEqual(scheduler.lease("cli", kinds=("cli",)).request_id, "req-a")
        self.assertEqual(scheduler.lease("cli", kinds=("cli",)).job_id, other)
        self.assertEqual(self.reason(scheduler, second), "provider_busy")

    def test_capacity_inputs_are_validated(self):
        scheduler = self.open()
        for arguments in (dict(remaining=-1), dict(remaining=1.5), dict(remaining=True), dict(reserve=-1),
                          dict(ttl_ms=None), dict(billing="free"), dict(billing="Included"), dict(unit="")):
            with self.subTest(**arguments), self.assertRaises(ValueError):
                self.observe(scheduler, **arguments)
        self.assertEqual(scheduler.status()["windows"], [])


class ExhaustedProviderTests(CliCase):
    def exhaust(self, scheduler, reset_ms):
        self.observe(scheduler)
        job_id = self.submit(scheduler, "req-a")
        cli = FakeCLI({"req-a": [{"fail": "quota", "reset_ms": reset_ms}, {"ok": {}}]})
        self.assertEqual(run_fake_cli(scheduler, cli)[1], "queued")
        return job_id, cli

    def test_documented_reset_is_honored_and_needs_a_status_from_after_it(self):
        scheduler = self.open()
        job_id, cli = self.exhaust(scheduler, self.clock.now_ms() + HOUR)
        self.observe(scheduler, remaining=9_000, source="owner")  # optimistic, and before the reset
        self.assertEqual(self.reason(scheduler, job_id), "provider_suspended:quota")
        self.assertEqual(self.window(scheduler)["observed"], 9_000, "recorded as given, not rewritten")
        scheduler.submit("req-local", {})
        self.assertEqual(run_fake_worker(scheduler)[1], "committed", "local work continues")
        self.clock.advance(HOUR)
        self.assertEqual(self.reason(scheduler, job_id), "capacity_stale", "the old status predates the reset")
        self.observe(scheduler)
        self.assertEqual(run_fake_cli(scheduler, cli)[1], "committed")
        self.assertEqual(cli.calls, [("req-a", 1), ("req-a", 2)])
        self.assertEqual(self.job(scheduler, job_id)["failures"], 0, "exhaustion is not the job's fault")

    def test_unknown_reset_waits_for_a_deliberate_check_of_every_window(self):
        scheduler = self.open()
        self.observe(scheduler, window="weekly")
        job_id, cli = self.exhaust(scheduler, None)
        self.clock.advance(12 * HOUR)
        self.assertEqual(self.reason(scheduler, job_id), "provider_suspended:quota")
        self.observe(scheduler, window="five_hour")
        self.assertEqual(self.reason(scheduler, job_id), "capacity_stale", "the weekly window is unchecked")
        self.observe(scheduler, window="weekly")
        self.assertEqual(run_fake_cli(scheduler, cli)[1], "committed")

    def test_a_reset_time_that_is_not_in_the_future_cannot_cause_a_retry_loop(self):
        scheduler = self.open()
        job_id, cli = self.exhaust(scheduler, self.clock.now_ms() - HOUR)
        for _ in range(3):
            self.clock.advance(HOUR)
            self.assertEqual(self.reason(scheduler, job_id), "provider_suspended:quota")
        self.assertEqual(cli.calls, [("req-a", 1)])

    def test_exhaustion_suspends_one_provider_only(self):
        scheduler = self.open()
        self.exhaust(scheduler, None)
        self.observe(scheduler, "codex")
        self.submit(scheduler, "req-other", provider="codex")
        lease, outcome = run_fake_cli(scheduler, FakeCLI({"req-other": [{"ok": {}}]}))
        self.assertEqual((lease.provider, outcome), ("codex", "committed"))
        self.assertEqual([(h["provider"], h["reason"]) for h in scheduler.status()["holds"]],
                         [("claude", "quota")])

    def test_auth_policy_and_billing_blocks_need_the_owner(self):
        for failure in ("auth", "policy", "unknown_charge"):
            with self.subTest(failure):
                scheduler = self.open(self.root / failure)
                self.observe(scheduler, "claude")
                self.observe(scheduler, "codex")
                blocked = self.submit(scheduler, f"{failure}-1")
                waiting = self.submit(scheduler, f"{failure}-2")
                cli = FakeCLI({f"{failure}-1": [{"fail": failure}, {"ok": {}}], f"{failure}-2": [{"ok": {}}],
                               f"{failure}-other": [{"ok": {}}]})
                self.assertEqual(run_fake_cli(scheduler, cli)[1], "blocked")
                self.observe(scheduler, "claude")  # neither an observation nor time may lift it
                self.clock.advance(HOUR)
                self.observe(scheduler, "claude")
                self.assertEqual(self.reason(scheduler, waiting), f"provider_suspended:{failure}")
                self.submit(scheduler, f"{failure}-other", provider="codex")
                self.assertEqual(run_fake_cli(scheduler, cli)[0].provider, "codex")
                scheduler.resume_provider("claude")
                self.assertEqual(run_fake_cli(scheduler, cli)[0].request_id, f"{failure}-2")
                self.assertEqual(self.state(scheduler, blocked), ("blocked", failure))
                scheduler.requeue(blocked)
                self.assertEqual(run_fake_cli(scheduler, cli)[0].request_id, f"{failure}-1")

    def test_the_owner_override_does_not_lift_a_quota_hold(self):
        scheduler = self.open()
        job_id, _ = self.exhaust(scheduler, None)
        scheduler.resume_provider("claude")
        self.assertEqual(self.reason(scheduler, job_id), "provider_suspended:quota")


class ChildSlotTests(CliCase):
    def child(self, scheduler, name, provider="claude", lead="claude", **options):
        return self.submit(scheduler, name, provider=provider, lead=lead, **options)

    def lease(self, scheduler):
        return scheduler.lease("cli", kinds=("cli",))

    def ready(self, cap):
        scheduler = self.open()
        self.observe(scheduler, "claude")
        self.observe(scheduler, "codex")
        scheduler.set_child_cap(cap)
        return scheduler

    def test_default_cap_is_zero_and_cap_is_bounded(self):
        scheduler = self.open()
        self.observe(scheduler)
        job_id = self.child(scheduler, "helper")
        self.assertEqual(self.reason(scheduler, job_id), "no_child_slot")
        for cap in (3, -1, True, "1"):
            with self.assertRaises(ValueError):
                scheduler.set_child_cap(cap)

    def test_cap_is_shared_across_providers(self):
        scheduler = self.ready(cap=1)
        self.child(scheduler, "one", "claude")
        two = self.child(scheduler, "two", "codex")
        self.assertIsNotNone(self.lease(scheduler))
        self.assertEqual(self.reason(scheduler, two), "no_child_slot")
        self.assertEqual(scheduler.status()["children_open"], 1)

    def test_a_helper_does_not_take_the_lead_slot_of_its_provider(self):
        scheduler = self.ready(cap=1)
        self.child(scheduler, "helper")
        self.submit(scheduler, "lead-work")
        self.assertEqual({self.lease(scheduler).request_id, self.lease(scheduler).request_id},
                         {"helper", "lead-work"})

    def test_only_the_delegation_owner_may_add_children(self):
        scheduler = self.ready(cap=2)
        codex = self.child(scheduler, "from-codex", "codex", lead="codex")
        self.assertEqual(self.reason(scheduler, codex), "not_delegation_owner")
        self.child(scheduler, "from-claude")
        lease = self.lease(scheduler)
        self.assertEqual(lease.request_id, "from-claude")
        self.assertRejected("children_still_open", scheduler.transfer_delegation, "codex")
        scheduler.fail(lease, "transient")
        scheduler.transfer_delegation("codex")
        self.assertEqual(scheduler.status()["delegation_owner"], "codex")
        self.assertEqual(self.lease(scheduler).request_id, "from-codex")
        with self.assertRaises(ValueError):
            scheduler.transfer_delegation("tas-scout")

    def test_a_child_cannot_be_a_lead(self):
        scheduler = self.ready(cap=1)
        with self.assertRaises(ValueError):
            self.child(scheduler, "nested", lead="tas-infrastructure")

    def test_child_commitments_count_against_capacity(self):
        scheduler = self.ready(cap=2)
        self.observe(scheduler, "claude", remaining=1_500)
        self.child(scheduler, "one")
        two = self.child(scheduler, "two")
        self.assertIsNotNone(self.lease(scheduler))
        self.assertEqual(self.reason(scheduler, two), "budget_exceeded")

    def test_timed_out_child_keeps_slot_scope_and_budget_until_closure(self):
        scheduler = self.ready(cap=1)
        job_id = self.child(scheduler, "hung", scopes=["src/x"])
        other = self.child(scheduler, "other", "codex")
        scheduler.submit("local-x", {}, scopes=["src/x/y.py"])
        lease, _ = run_fake_cli(scheduler, FakeCLI({"hung": [{"hang": True}]}))
        self.clock.advance(5 * MINUTE)
        scheduler.recover()
        self.assertEqual(self.state(scheduler, job_id), ("blocked", "closure_unconfirmed"))
        self.assertEqual(self.reason(scheduler, other), "no_child_slot")
        self.assertIsNone(run_fake_worker(scheduler), "scope is still held")
        self.assertEqual(self.window(scheduler)["committed"], 800, "and so is its budget")
        self.assertRejected("lease_expired", scheduler.complete, lease)
        self.assertRejected("not_awaiting_closure", scheduler.confirm_closed, job_id, 2)

        self.assertEqual(scheduler.confirm_closed(job_id, 1, used={"tokens": 300}), "queued")
        status, window = scheduler.status(), self.window(scheduler)
        self.assertEqual((status["children_open"], window["committed"], window["spent"]), (0, 0, 300))
        self.assertEqual(run_fake_worker(scheduler)[0].request_id, "local-x")

    def test_a_cancelled_child_holds_its_slot_until_closure_is_established(self):
        scheduler = self.ready(cap=1)
        redundant = self.child(scheduler, "redundant")
        other = self.child(scheduler, "other", "codex")
        lease = self.lease(scheduler)
        scheduler.cancel(redundant, "decisive result elsewhere")
        self.assertEqual(self.reason(scheduler, other), "no_child_slot")
        self.assertEqual(scheduler.release(lease, used={"tokens": 10}), "cancelled")
        self.assertEqual(self.lease(scheduler).request_id, "other")


if __name__ == "__main__":
    unittest.main()
