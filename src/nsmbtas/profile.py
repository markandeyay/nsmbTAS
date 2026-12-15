"""Canonical identities for the synthetic adapter only."""

from dataclasses import asdict, dataclass
from hashlib import sha256
import json


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      allow_nan=False, ensure_ascii=False).encode("utf-8")


def digest(value) -> str:
    return sha256(canonical(value)).hexdigest()


@dataclass(frozen=True, slots=True)
class Profile:
    schema: int = 1
    platform: str = "synthetic-ds"
    core: str = "offline"
    build: str = "1"
    rom_sha256: None = None
    firmware: None = None
    clock_seconds: int = 0
    save_policy: str = "empty"
    boot: str = "power-on"
    sample_phase: str = "after"
    sync: str = "consume-lag"

    def __post_init__(self):
        if type(self.clock_seconds) is not int or self.clock_seconds < 0:
            raise ValueError("invalid initial clock")
        for name, field in self.__dataclass_fields__.items():
            if name != "clock_seconds" and (
                type(getattr(self, name)) is not type(field.default)
                or getattr(self, name) != field.default
            ):
                raise ValueError(f"unsupported synthetic profile field: {name}")

    @property
    def digest(self) -> str:
        return digest(asdict(self))
