#!/usr/bin/env python3
"""Generates the logo in docs/img/. Edit here, then re-run (`make logo`).

The mark is a vessel seen side-on, heading right: a masthead light above, a fin keel
below, on one vertical line (x=32 of 64). The light is what Lightkeel shows (task views,
history, traces); the keel is what keeps it steady (Postgres, fenced leases, delivery
once). A gap across the hull is the waterline. The name is drawn with the mast's stroke,
and the dot of its i is the lamp.
"""
import pathlib
import shutil
import subprocess

OUT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "img"

FATHOM = "#0F2E3A"  # the mark, the name and text
LAMP = "#F4A51C"  # only for light: the lamp and the dot of the i
BEAM = "#F8CF7A"  # the beam ahead of the lamp
STEEL = "#6B8793"  # the waterline
CHART = "#EEF3F2"  # paper, and the mark on Fathom
STEEL_ON_DARK = "#8FA9B3"


def mark(ink=FATHOM, steel=STEEL, uid="m"):
    """64 x 64. Below 48 px use small_mark."""
    hull = "M6.5 33.6 L58.5 30.6 C55.6 38.2 49 42.2 39 42.2 H13.5 C10 42.2 7.4 39.2 6.5 33.6 Z"
    keel = "M28.4 41 H36.8 L33.4 57.3 Q32.8 58.9 31.4 58.6 L29.5 58.1 Z"
    return (
        f'<path d="M35.6 10.2 L62 5.4 V15 Z" fill="{BEAM}"/>'
        f'<rect x="30.7" y="12" width="2.6" height="21" fill="{ink}"/>'
        f'<circle cx="32" cy="10.2" r="4.4" fill="{LAMP}"/>'
        # The waterline: the hull above it and below it, with a gap between.
        f'<defs><clipPath id="{uid}a"><rect width="64" height="36.6"/></clipPath>'
        f'<clipPath id="{uid}b"><rect y="38.8" width="64" height="30"/></clipPath></defs>'
        f'<path d="{hull}" fill="{ink}" clip-path="url(#{uid}a)"/>'
        f'<path d="{hull} {keel}" fill="{ink}" clip-path="url(#{uid}b)"/>'
        f'<path d="M1.6 37.7 H5.2 M58.4 37.7 H62.4" stroke="{steel}" stroke-width="2.2" stroke-linecap="round"/>'
    )


def small_mark(ink=FATHOM):
    """For 16 to 48 px: the same parts, thicker, without the beam and the waterline."""
    return (
        f'<rect x="29.5" y="12" width="5" height="22" fill="{ink}"/>'
        f'<circle cx="32" cy="11" r="7.5" fill="{LAMP}"/>'
        f'<path d="M4 33 L60 29.5 C57 40 49 45.5 38 45.5 H13 C8.5 45.5 5 41 4 33 Z '
        f'M26.5 44 H38 L34.5 60 Q33.5 62 31.5 61.6 L28 61 Z" fill="{ink}"/>'
    )


STROKE = 4.4


def name(ink=FATHOM):
    """lightkeel in monoline lowercase: baseline 40, x-height 18, ascender 6. Returns the
    paths and their width."""
    out = []

    def s(d):
        out.append(
            f'<path d="{d}" fill="none" stroke="{ink}" stroke-width="{STROKE}" '
            'stroke-linecap="round" stroke-linejoin="round"/>'
        )

    x = 0
    s(f"M{x} 6 V40")  # l
    x += 10
    s(f"M{x} 18 V40")  # i, whose dot is the lamp
    out.append(f'<circle cx="{x}" cy="8.6" r="3.2" fill="{LAMP}"/>')
    x += 10
    cx = x + 10  # g
    s(f"M{cx + 10} 29 A10 11 0 1 1 {cx + 10} 28.9 M{cx + 10} 18 V42 C{cx + 10} 52 {cx - 9} 53 {cx - 9} 44.5")
    x = cx + 20
    s(f"M{x} 6 V40 M{x} 28 C{x} 21 {x + 5} 18 {x + 9} 18 C{x + 14} 18 {x + 18} 21 {x + 18} 28 V40")  # h
    x += 28
    s(f"M{x + 4} 8 V34 C{x + 4} 38 {x + 6} 40 {x + 10} 40 M{x - 2} 18 H{x + 11}")  # t
    x += 20
    s(f"M{x} 6 V40 M{x + 15} 18 L{x} 31 M{x + 5} 27 L{x + 16} 40")  # k
    x += 25
    for _ in range(2):  # e e
        s(f"M{x} 29 H{x + 22} A11 11 0 1 0 {x + 19.2} 36.3")
        x += 31
    s(f"M{x} 6 V40")  # l
    return "".join(out), x + STROKE / 2


def svg(view_box, width, height, body, title, background=None):
    fill = f'<rect width="100%" height="100%" fill="{background}"/>' if background else ""
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{view_box}" width="{width}" height="{height}" '
        f'role="img" aria-label="{title}"><title>{title}</title>{fill}{body}</svg>\n'
    )


def logo(ink=FATHOM, steel=STEEL, uid="l"):
    """The mark, then the name at 80% sitting on the waterline."""
    text, text_width = name(ink)
    width = 76 + text_width * 0.8 + 8
    body = f'<g transform="translate(2 0)">{mark(ink, steel, uid)}</g><g transform="translate(78 5.7) scale(.8)">{text}</g>'
    return svg(f"0 0 {width:g} 64", round(width * 4), 256, body, "Lightkeel")


def main():
    files = {
        "logo.svg": logo(),
        "logo-dark.svg": logo(CHART, STEEL_ON_DARK, "d"),
        "mark.svg": svg("0 0 64 64", 256, 256, mark(), "Lightkeel"),
        "mark-small.svg": svg("0 0 64 64", 64, 64, small_mark(), "Lightkeel"),
        "avatar.svg": svg(
            "0 0 64 64", 512, 512,
            f'<g transform="translate(6 5) scale(.8125)">{mark(CHART, STEEL_ON_DARK, "a")}</g>',
            "Lightkeel", FATHOM,
        ),
    }
    for file, text in files.items():
        (OUT / file).write_text(text)
    # GitHub takes a PNG avatar; render it when rsvg-convert is there.
    if shutil.which("rsvg-convert"):
        subprocess.run(["rsvg-convert", "-w", "512", "-h", "512", str(OUT / "avatar.svg"),
                        "-o", str(OUT / "avatar-512.png")], check=True)
    print("wrote", ", ".join(files), "to", OUT)


if __name__ == "__main__":
    main()
