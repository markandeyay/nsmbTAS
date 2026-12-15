from dataclasses import asdict, FrozenInstanceError
import unittest

from src.nsmbtas.profile import Profile, canonical


class ProfileTests(unittest.TestCase):
    def test_stable_digest(self):
        profile = Profile()
        self.assertEqual(profile.digest,
                         "1600f3b7d93256bdcded660115058665540f16ab973d9c26fbeef17231fc5b3b")
        self.assertEqual(Profile(**asdict(profile)).digest, profile.digest)
        self.assertNotEqual(profile.digest, Profile(clock_seconds=1).digest)
        self.assertEqual(canonical({"b": 1, "a": None}), b'{"a":null,"b":1}')
        with self.assertRaises(FrozenInstanceError):
            profile.schema = 2

    def test_unsupported_settings(self):
        for key, value in (("schema", 2), ("schema", True), ("clock_seconds", 1.0),
                           ("clock_seconds", -1), ("save_policy", "existing"),
                           ("rom_sha256", "a" * 64), ("sample_phase", "before"),
                           ("sync", "ignore-lag"), ("core", "real")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                Profile(**{key: value})
