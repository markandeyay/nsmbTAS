# Offline replay fixture

Run from the replay checkout with CPython 3.14.2, the tested runtime. Only the standard library is needed. These commands disable site initialization and bytecode writes.

```powershell
python -B -S -m unittest discover -s tests -v
python -B -S -m src.nsmbtas.replay tests/fixtures/synthetic.txt
```

The CLI emits a versioned JSON summary of SHA-256 identities and post-input boundaries. The eight-frame fixture ends at S_8. Tests pin the default profile and terminal digest. A changed touch flag on input 3 must first diverge at S_4. A lagged row consumes its index without polling controls, so changing its held keys changes input identity while leaving the synthetic trace unchanged.

## Format

The first line is `synthetic-v1`. Each following ASCII line has the form `|index|buttons|xxx yyy contact|command|lag|` with a final newline. Indices start at zero. The 13 button columns in order are Right, Left, Down, Up, A, Y, B, X, Start, L, R, Select and Debug. Their pressed markers are `RLDUAYBXSLRTD`. A space or dot denotes release. Debug is rejected. Commands 0 and 1 represent normal and lid input. Reset, microphone and other commands fail explicitly. Contact and lag are independent binary flags. Positions are zero-padded integers in 0–255 and 0–191.

The reader keeps original bytes, line references and normalization records. Encoding uses LF and neutral dots. Original identity covers the exact file. Semantic identity covers the ordered normalized frames. Synthetic profile v1 has no ROM or firmware. Its digest covers all explicit settings. The state is a hash chain over polled inputs, with a separate boundary digest that includes lag, profile and frame. A bad batch leaves the previous state intact.

Limits are 64 KiB, 1,024 frames and 16 live snapshot handles per instance. Release handles after use. Compare full traces from power-on. The adapter cannot load game data, decode a historical DSM, convert BK2 or validate emulator timing. Real adapters require separately verified mappings and profiles. See [input format](../../engine/INPUT_FORMAT.md) and [determinism](../../engine/DETERMINISM.md).
