"""Deterministic local adapter for exercising replay boundaries without a ROM."""

import argparse
from dataclasses import asdict, dataclass
from itertools import zip_longest
from pathlib import Path

from .inputs import MAX_BYTES, MAX_FRAMES, Frame, read_movie
from .profile import Profile, canonical, digest


class Desync(ValueError):
    def __init__(self, boundary: int):
        self.boundary = boundary
        super().__init__(f"desync at S_{boundary}")


class ProfileMismatch(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class State:
    profile: str
    boundary: int
    value: str
    lag: bool

    @property
    def digest(self) -> str:
        return digest(asdict(self))


class Adapter:
    """One power-on session. Snapshot handles are meaningful only within this instance."""

    def __init__(self, profile: Profile):
        self._state = State(profile.digest, 0, digest(["boot", profile.digest]), False)
        self._snapshots: dict[object, State] = {}

    @property
    def state(self) -> State:
        return self._state

    def advance(self, frames: list[Frame] | tuple[Frame, ...], expected: str) -> tuple[State, ...]:
        state = self.state
        if expected != state.digest:
            raise Desync(state.boundary)
        if len(frames) > MAX_FRAMES - state.boundary:
            raise ValueError("frame budget exceeded")
        trace = []
        for frame in frames:
            if frame.index != state.boundary:
                raise ValueError("non-contiguous batch")
            # Synthetic lag consumes a row without polling controls.
            value = state.value if frame.lag else digest([state.value, asdict(frame)])
            state = State(state.profile, state.boundary + 1, value, frame.lag)
            trace.append(state)
        self._state = state
        return tuple(trace)

    def snapshot(self) -> object:
        if len(self._snapshots) >= 16:
            raise ValueError("release a snapshot before allocating another")
        handle = object()
        self._snapshots[handle] = self.state
        return handle

    def restore(self, handle: object, expected: str) -> None:
        if handle not in self._snapshots:
            raise ValueError("unknown or expired snapshot")
        saved = self._snapshots[handle]
        if saved.digest != expected:
            raise Desync(saved.boundary)
        self._state = saved

    def release(self, handle: object) -> None:
        self._snapshots.pop(handle, None)


def compare(expected: tuple[State, ...], observed: tuple[State, ...]) -> None:
    """Compare complete power-on traces, including trailing boundaries."""
    if not expected:
        raise ValueError("empty reference trace")
    for boundary, (left, right) in enumerate(zip_longest(expected, observed), 1):
        if left is None or right is None:
            raise Desync(boundary)
        if left.profile != expected[0].profile or right.profile != left.profile:
            raise ProfileMismatch("incompatible replay profiles")
        if left.boundary != boundary or left != right:
            raise Desync(boundary)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    args = parser.parse_args()
    with args.fixture.open("rb") as source:
        movie = read_movie(source.read(MAX_BYTES + 1))
    profile = Profile()
    worker = Adapter(profile)
    trace = worker.advance(movie.frames, worker.state.digest)
    print(canonical({
        "schema": 1, "profile": profile.digest, "original": movie.original_digest,
        "inputs": movie.input_digest, "boundaries": [state.digest for state in trace],
    }).decode("ascii"))


if __name__ == "__main__":
    main()
