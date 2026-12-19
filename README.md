# New Super Mario Bros. (DS), warps, in 20:18.381

A tool-assisted speedrun of *New Super Mario Bros.* for the Nintendo DS that finishes 14 frames
ahead of the published "warps" run by clockwatcher and Hartmann. It was found and verified
with [**TAS Lab**](https://github.com/markandeyay/TAS-Lab), a research engine for deterministic
experimentation on tool-assisted speedruns. This repository is the case study for the
engine's first application.

[![Gameplay video of the run on YouTube](https://img.youtube.com/vi/W0ToNnvqOn8/maxresdefault.jpg)](https://youtu.be/W0ToNnvqOn8)

**[Watch the run on YouTube](https://youtu.be/W0ToNnvqOn8)**

## Result

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/timing-dark.svg">
  <img alt="The movie is 14 frames ahead of the reference at the end of input, at the final level clear, when the credits load and when the Staff Credits appear" src="assets/timing-light.svg" width="880">
</picture>

| | Reference ([4647M](https://tasvideos.org/4647M)) | This movie | Difference |
|---|---|---|---|
| Input frames | 72,905 | 72,891 | 14 |
| Time | 20:18.615 | 20:18.381 | 0.234 s |
| Final level cleared | 73,553 | 73,539 | 14 |
| Credits loaded | 74,476 | 74,462 | 14 |
| Staff Credits on screen | 74,800 | 74,786 | 14 |

Frames are counted from power-on. Times are input frames divided by the console's frame rate
of 59.8261 Hz, the convention TASVideos uses. The last three rows are the frames at which the
same game event was observed in each run; the Staff Credits row is a matched sample of the
credits screen, not its first visible frame.

The movie plays the same category, game version and emulator as the reference: any% with
warps, the US release, DeSmuME 0.9.9.

## Method

The work treats a speedrun as an optimization problem with an exact, replayable objective:
the number of frames a fixed input sequence takes to reach the ending.

1. **Reproduce the reference.** The published movie was replayed from power-on several
   times, and its state trace was identical each time. Everything after is measured against
   that trace.
2. **Search within levels.** The run was divided at level boundaries. Within a level, the
   engine proposed edits to the reference's inputs, replayed each candidate on the emulator
   and kept those that reached the level's end sooner.
3. **Carry gains through the whole run.** A frame saved in one level is not automatically a
   frame saved at the end, because what follows can respond differently to an earlier arrival.
   Candidates that gained locally were therefore replayed through to the credits, and only
   the measured whole-run result was counted. Local gains were never added together.
4. **Adapt prior work.** The inputs for World 8-7 are adapted from the published "warpless"
   run by Glitchman24, Soig and clockwatcher.
5. **Verify independently.** The final movie was checked by a separate procedure with its
   own playback and observation tooling, described below.

The engine's general machinery for steps 1, 2 and 5 is published, with a synthetic game in
place of a commercial one, as [TAS Lab](https://github.com/markandeyay/TAS-Lab). The emulator
integration and the game-specific tooling are not published. The documentation
covers the [problem formulation](https://github.com/markandeyay/TAS-Lab/blob/main/docs/concepts.md),
the [search algorithms](https://github.com/markandeyay/TAS-Lab/blob/main/docs/search.md) and
the [verification model](https://github.com/markandeyay/TAS-Lab/blob/main/docs/verification.md).

## Verification

The numbers above come from a verification pass kept separate from the search that
produced the movie:

- **Reconstruction.** The movie's derivation from the two published movies was reconstructed
  independently of the search, so that every difference from those sources is accounted for.
- **Fresh playback.** It was played from power-on in a new emulator process with no save
  data, using the emulator's own movie playback. No inputs were injected and memory was only
  read.
- **Input readback.** The controller state the emulator reported for each frame was compared
  with the movie, to rule out a playback that looks right while applying different input.
- **Ending.** Playback reached the Staff Credits, 14 frames earlier than the reference at
  each of the points in the table above.
- **Necessity of the last input.** With the final input frame removed, the game does not
  reach the ending.

This establishes, from one complete independent playback, that the movie completes the game
14 frames sooner than the reference under the stated emulator and settings. It is not a
statement about optimality.

## Status

This result has not been submitted to TASVideos and has not been reviewed or accepted there.
The comparison on this page is with publication 4647M only.

The input file is not distributed here, and this repository contains no game data. Where in
the run the frames are saved is not described; the list of edits is unpublished.

## Credits and references

- clockwatcher and Hartmann, *New Super Mario Bros.* (DS) "warps" in 20:18.615,
  [TASVideos publication 4647M](https://tasvideos.org/4647M) (2022). The reference for this
  run, and the movie it is derived from.
- Glitchman24, Soig and clockwatcher, *New Super Mario Bros.* (DS) "warpless" in 40:35.208,
  [TASVideos publication 5704M](https://tasvideos.org/5704M) (2023). The inputs for World 8-7
  are adapted from this run.
- The [DeSmuME](https://desmume.org) developers, for the emulator the reference and this
  movie run on.
- [TASVideos](https://tasvideos.org), for publishing movies in a form that others can build on.

*New Super Mario Bros.* is a trademark of Nintendo. This project is not affiliated with or
endorsed by Nintendo.

The figure is generated by [`tools/timing_figure.py`](tools/timing_figure.py).
