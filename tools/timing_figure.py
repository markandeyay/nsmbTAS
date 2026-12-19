"""Draw assets/timing-light.svg and assets/timing-dark.svg from the measured frame counts.

    python tools/timing_figure.py            # rewrite the figures
    python tools/timing_figure.py --check    # fail if a committed figure is out of date

Standard library only. The numbers below are the whole data set.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FRAME_RATE = 59.82609828808082      # Nintendo DS frames per second

# (label, reference frame, improved frame), counted from power-on
MILESTONES = [
    ("End of input", 72_905, 72_891),
    ("Final level cleared", 73_553, 73_539),
    ("Credits loaded", 74_476, 74_462),
    ("Staff Credits on screen", 74_800, 74_786),
]

THEMES = {
    "light": {"ink": "#1f2328", "muted": "#59636e", "faint": "#818b98", "rule": "#d1d9e0",
              "accent": "#1757ac", "ground": "#ffffff"},
    "dark": {"ink": "#f0f6fc", "muted": "#9198a1", "faint": "#6e7681", "rule": "#3d444d",
             "accent": "#519ced", "ground": "#0d1117"},
}
SANS = "-apple-system,BlinkMacSystemFont,'Segoe UI','Noto Sans',Helvetica,Arial,sans-serif"
MONO = "ui-monospace,SFMono-Regular,'SF Mono',Menlo,Consolas,'Liberation Mono',monospace"


def clock(frames: int) -> str:
    seconds = frames / FRAME_RATE
    return f"{int(seconds // 60)}:{seconds % 60:06.3f}"


def figure(t: dict) -> str:
    out = []

    def text(x, y, content, size=13, color="ink", weight=400, anchor="start", mono=False, spacing=0):
        family = f' font-family="{MONO}"' if mono else ""
        track = f' letter-spacing="{spacing}"' if spacing else ""
        out.append(f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" fill="{t[color]}" '
                   f'text-anchor="{anchor}"{family}{track}>{content}</text>')

    def line(x1, y1, x2, y2, color="rule", width=1):
        out.append(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{t[color]}" stroke-width="{width}"/>')

    def dot(x, y, r, color):
        out.append(f'<circle cx="{x}" cy="{y}" r="{r}" fill="{t[color]}" stroke="{t["ground"]}" stroke-width="1.5"/>')

    reference, improved = MILESTONES[0][1], MILESTONES[0][2]
    gain = reference - improved
    text(0, 22, "IMPROVEMENT", size=11, color="faint", weight=600, spacing=1.2)
    text(0, 78, f"{gain} frames", size=46, weight=600, spacing=-1)
    text(0, 106, f"{gain / FRAME_RATE:.3f} s of input", size=14, color="muted")
    line(0, 132, 232, 132)
    text(0, 162, clock(reference), size=15, color="muted", mono=True)
    text(104, 162, "reference", size=13, color="muted")
    text(0, 188, clock(improved), size=15, mono=True, weight=600)
    text(104, 188, "this movie", size=13)

    left, a, b = 300, 652, 792                  # row labels, improved dot, reference dot
    text(left, 22, "FRAMES FROM POWER-ON", size=11, color="faint", weight=600, spacing=1.2)
    text(a, 22, "this movie", size=11, color="muted", anchor="middle")
    text(b, 22, "reference", size=11, color="muted", anchor="middle")
    for row, (label, slow, fast) in enumerate(MILESTONES):
        y = 62 + 46 * row
        line(left, y + 22, 880, y + 22)
        text(left, y + 5, label, size=14)
        line(a, y, b, y, color="faint", width=1.5)
        text((a + b) // 2, y - 8, f"−{slow - fast}", size=11, color="muted", anchor="middle")
        dot(a, y, 4.5, "accent")
        dot(b, y, 3.6, "faint")
        text(a - 12, y + 5, f"{fast:,}", size=13, mono=True, anchor="end", weight=600)
        text(b + 12, y + 5, f"{slow:,}", size=13, color="muted", mono=True)
    body = "\n".join(out)
    title = "Timing of the improved movie against the reference at four points in the ending"
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 880 232" width="880" height="232" role="img" '
            f'aria-label="{title}" font-family="{SANS}">\n<title>{title}</title>\n{body}\n</svg>\n')


def main() -> int:
    files = {f"timing-{name}.svg": figure(theme) for name, theme in THEMES.items()}
    if "--check" in sys.argv:
        stale = [n for n, s in files.items()
                 if not (ROOT / "assets" / n).exists() or (ROOT / "assets" / n).read_text(encoding="utf-8") != s]
        print("out of date: " + ", ".join(stale) if stale else "figures are up to date")
        return 1 if stale else 0
    for name, svg in files.items():
        (ROOT / "assets" / name).write_text(svg, encoding="utf-8", newline="\n")
    print(f"wrote {', '.join(files)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
