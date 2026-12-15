"""Small, strictly versioned pipe fixture. Never interpret real DSM as a fixture."""

from dataclasses import asdict, dataclass
from hashlib import sha256
import re

from .profile import digest


MAX_BYTES = 64 * 1024
MAX_FRAMES = 1024
HEADER = b"synthetic-v1"
COLUMNS = ("Right", "Left", "Down", "Up", "A", "Y", "B", "X",
           "Start", "L", "R", "Select", "Debug")
MARKS = "RLDUAYBXSLRTD"
ROW = re.compile(rb"\|([0-9]{1,4})\|([ -~]{13})\|([0-9]{3}) ([0-9]{3}) ([01])\|([0-9]+)\|([01])\|")


class UnsupportedControl(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Frame:
    index: int
    held: tuple[str, ...]
    x: int
    y: int
    contact: bool
    commands: int
    lag: bool

    def __post_init__(self):
        if type(self.index) is not int or not 0 <= self.index < MAX_FRAMES:
            raise ValueError("invalid frame index")
        if type(self.x) is not int or type(self.y) is not int or not (
            0 <= self.x <= 255 and 0 <= self.y <= 191
        ):
            raise ValueError("stylus outside DS screen")
        if type(self.contact) is not bool or type(self.lag) is not bool:
            raise ValueError("invalid flag")
        if type(self.commands) is not int or self.commands not in (0, 1):
            raise UnsupportedControl("only the synthetic lid command is supported")
        if self.held != tuple(key for key in COLUMNS[:-1] if key in self.held):
            raise UnsupportedControl("unknown, duplicate or unordered control")

    @property
    def row_number(self) -> int:
        return self.index + 2

    def encode(self) -> str:
        buttons = "".join(mark if key in self.held else "."
                          for key, mark in zip(COLUMNS, MARKS, strict=True))
        return (f"|{self.index}|{buttons}|{self.x:03} {self.y:03} {int(self.contact)}"
                f"|{self.commands}|{int(self.lag)}|\n")


@dataclass(frozen=True, slots=True)
class Movie:
    original: bytes
    frames: tuple[Frame, ...]

    @property
    def normalizations(self) -> tuple[tuple[int, str], ...]:
        changes = []
        for row, line in enumerate(self.original.splitlines(keepends=True), 1):
            if line.endswith(b"\r\n"):
                changes.append((row, "CRLF to LF"))
            if row > 1 and b" " in line.split(b"|")[2]:
                changes.append((row, "neutral spaces to dots"))
        return tuple(changes)

    @property
    def original_digest(self) -> str:
        return sha256(self.original).hexdigest()

    @property
    def input_digest(self) -> str:
        return digest([asdict(frame) for frame in self.frames])

    def encode(self) -> bytes:
        return HEADER + b"\n" + "".join(frame.encode() for frame in self.frames).encode("ascii")


def read_movie(data: bytes) -> Movie:
    if len(data) > MAX_BYTES or not data.endswith(b"\n"):
        raise ValueError("oversized or truncated fixture")
    header, *rows = data.replace(b"\r\n", b"\n").split(b"\n")[:-1]
    if header != HEADER or not 1 <= len(rows) <= MAX_FRAMES:
        raise ValueError("expected a bounded synthetic-v1 movie")
    frames = []
    for index, row in enumerate(rows):
        match = ROW.fullmatch(row)
        if not match or match[1] != str(index).encode("ascii"):
            raise ValueError(f"malformed or out-of-order row {index + 2}")
        held = []
        for key, mark, value in zip(COLUMNS, MARKS, match[2].decode("ascii"), strict=True):
            if value in ". ":
                continue
            if value != mark or key == "Debug":
                raise UnsupportedControl(f"unsupported control at row {index + 2}, {key}")
            held.append(key)
        if match[6] not in (b"0", b"1"):
            raise UnsupportedControl(f"unsupported command at row {index + 2}")
        frames.append(Frame(index, tuple(held), int(match[3]), int(match[4]),
                            match[5] == b"1", int(match[6]), match[7] == b"1"))
    return Movie(data, tuple(frames))
