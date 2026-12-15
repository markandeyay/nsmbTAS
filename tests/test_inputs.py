from dataclasses import replace
from pathlib import Path
import unittest

from src.nsmbtas.inputs import MAX_BYTES, MAX_FRAMES, UnsupportedControl, read_movie


FIXTURE = Path(__file__).parent / "fixtures" / "synthetic.txt"


class InputTests(unittest.TestCase):
    def setUp(self):
        self.raw = FIXTURE.read_bytes()
        self.movie = read_movie(self.raw)

    def test_exact_mapping_and_round_trip(self):
        frames = self.movie.frames
        self.assertEqual([f.index for f in frames], list(range(8)))
        self.assertEqual([f.row_number for f in frames], list(range(2, 10)))
        self.assertEqual([f.held for f in frames], [
            (), ("A", "B"), (), ("A", "B", "L", "R"), ("Right",), ("B",), (), (),
        ])
        self.assertEqual([f.commands for f in frames], [0, 0, 0, 1, 0, 0, 0, 0])
        self.assertEqual([(f.x, f.y, f.contact) for f in frames[1:5]], [
            (0, 0, True), (0, 0, False), (255, 191, True), (31, 21, False),
        ])
        self.assertEqual(self.movie.encode(), self.raw)
        self.assertEqual(read_movie(self.movie.encode()).frames, frames)

    def test_columns_independently(self):
        marks = b"RLDUAYBXSLRT"
        names = "Right Left Down Up A Y B X Start L R Select".split()
        for i, key in enumerate(names):
            buttons = bytearray(b" " * 13)
            buttons[i] = marks[i]
            raw = self.raw.replace(b".............", bytes(buttons), 1)
            with self.subTest(key=key):
                self.assertEqual(read_movie(raw).frames[0].held, (key,))

    def test_normalized_input_and_original_identities(self):
        raw = self.raw.replace(b"\n", b"\r\n").replace(b"....A", b"    A")
        alternate = read_movie(raw)
        self.assertEqual(alternate.original, raw)
        self.assertEqual(self.movie.normalizations, ())
        self.assertIn((3, "neutral spaces to dots"), alternate.normalizations)
        self.assertEqual(len(alternate.normalizations), 11)
        self.assertNotEqual(alternate.original_digest, self.movie.original_digest)
        self.assertEqual(alternate.input_digest, self.movie.input_digest)
        self.assertEqual(alternate.encode(), self.raw)

    def test_reject_unknown_debug_reset_and_microphone(self):
        for before, after in [(b"....A", b"....Z"), (b"....A", b"....B"),
                              (b".............", b"............D"),
                              (b"|1|0|\n", b"|2|0|\n"), (b"|1|0|\n", b"|4|0|\n")]:
            with self.subTest(after=after), self.assertRaises(UnsupportedControl):
                read_movie(self.raw.replace(before, after, 1))
        with self.assertRaises(UnsupportedControl):
            replace(self.movie.frames[0], held=("Debug",))

    def test_reject_invalid_rows(self):
        for raw in (self.raw[:-1], self.raw[:-5] + b"\n", self.raw + b"\n",
                    self.raw.replace(b"|1|....", b"|2|...."),
                    self.raw.replace(b"255 191", b"256 191"),
                    self.raw.replace(b"255 191", b"255 192"),
                    self.raw.replace(b"000 000 1", b"000 000 2"),
                    self.raw.replace(b"....A", b"...A"),
                    self.raw.replace(b"synthetic-v1", b"version 2"),
                    b"synthetic-v1\n", b"x" * MAX_BYTES + b"\n",
                    b"synthetic-v1\n" + b"|0|.............|000 000 0|0|0|\n" * (MAX_FRAMES + 1)):
            with self.subTest(length=len(raw)), self.assertRaises(ValueError):
                read_movie(raw)
