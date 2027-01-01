//! The banner the server shows at start in a terminal: the logo's mark, drawn in 0s and 1s.
//!
//! The bits are the ASCII of `lightkeel`, read through the mark's cells row by row, so the
//! mark is made of its name. The colours keep the logo's meaning: the lamp and its beam in
//! amber, the hull above the waterline in chart white, and below it steel that darkens
//! with depth down the keel. At start a scan line comes down from the lamp to the keel and
//! turns flickering bits into the mark, in about 0.4 s.
//!
//! Shown only when standard output is a terminal and logs are not JSON, so log collectors
//! never see it. `LIGHTKEEL_BANNER=off` hides it, `static` shows it without the scan, and
//! `NO_COLOR` shows it plain.

use std::io::{IsTerminal, Write};
use std::time::Duration;

/// The mark, 45 by 19 cells. `L` lamp, `B` beam, `M` mast and `A` hull above the waterline,
/// `W` the waterline, `K` hull and keel below it. Drawn from `docs/img/mark.svg` with a
/// cell of 1.4 by 2.8 of its 64 units, placed so the waterline gap is one row.
const ART: [&str; 19] = [
    ".....................LLLL............BBBBBBB.",
    "....................LLLLLL..BBBBBBBBBBBBBBBB.",
    ".....................LLLL........BBBBBBBBBBB.",
    "......................MM.....................",
    "......................MM.....................",
    "......................MM.....................",
    "......................MM.....................",
    "......................MM.....................",
    "......................MM.....................",
    "....................AAMMAAAAAAAAAAAAAAAAA....",
    ".....AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA.....",
    ".WWW.....................................WWWW",
    ".......KKKKKKKKKKKKKKKKKKKKKKKKKKKK..........",
    "....................KKKKKK...................",
    "....................KKKKKK...................",
    ".....................KKKK....................",
    ".....................KKKK....................",
    ".....................KKK.....................",
    ".....................KKK.....................",
];
/// The first row below the waterline, where the depth shading starts.
const BELOW: usize = 12;
/// What the bits spell.
const NAME: &[u8] = b"lightkeel";
const MARGIN: &str = "  ";
const FRAME: Duration = Duration::from_millis(20);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    Lamp,
    Beam,
    Above,
    Water,
    Below,
}

impl Part {
    fn of(cell: u8) -> Option<Self> {
        match cell {
            b'L' => Some(Self::Lamp),
            b'B' => Some(Self::Beam),
            b'M' | b'A' => Some(Self::Above),
            b'W' => Some(Self::Water),
            b'K' => Some(Self::Below),
            _ => None,
        }
    }
}

/// How the terminal takes colour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Colors {
    /// `NO_COLOR`: bits only.
    Plain,
    Ansi256,
    TrueColor,
}

/// How to show the banner, if at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mode {
    pub colors: Colors,
    /// The scan at start.
    pub animate: bool,
}

impl Mode {
    /// From whether standard output is a terminal and the environment. None: no banner.
    pub fn detect(terminal: bool, env: impl Fn(&str) -> Option<String>) -> Option<Self> {
        let setting = env("LIGHTKEEL_BANNER")
            .unwrap_or_default()
            .to_ascii_lowercase();
        if !terminal
            || matches!(setting.as_str(), "off" | "0" | "false" | "no")
            || env("LOG_FORMAT").is_some_and(|f| f == "json")
            || env("TERM").is_some_and(|t| t == "dumb")
        {
            return None;
        }
        let colors = if env("NO_COLOR").is_some_and(|v| !v.is_empty()) {
            Colors::Plain
        } else if env("COLORTERM").is_some_and(|c| c == "truecolor" || c == "24bit") {
            Colors::TrueColor
        } else {
            Colors::Ansi256
        };
        Some(Self {
            colors,
            animate: colors != Colors::Plain && setting != "static",
        })
    }
}

/// What the banner says under the mark.
pub struct Banner<'a> {
    pub version: &'a str,
    pub address: &'a str,
    /// Where tasks are kept, such as `PostgreSQL`.
    pub store: &'a str,
}

impl Banner<'_> {
    /// Shows the banner on standard output, if it is a terminal and the environment allows.
    /// It is decoration: a failed write is ignored.
    pub fn show(&self) {
        let terminal = std::io::stdout().is_terminal();
        if let Some(mode) = Mode::detect(terminal, |name| std::env::var(name).ok()) {
            let _ = self.write(&mut std::io::stdout().lock(), mode);
        }
    }

    fn write(&self, out: &mut impl Write, mode: Mode) -> std::io::Result<()> {
        if mode.animate {
            let mut noise = Noise::seeded();
            write!(out, "\x1b[?25l")?; // no cursor while it draws
            for scan in 0..ART.len() {
                out.write_all(frame(mode.colors, Some(scan), &mut noise).as_bytes())?;
                out.flush()?;
                std::thread::sleep(FRAME);
                write!(out, "\x1b[{}A", ART.len())?;
            }
        }
        out.write_all(frame(mode.colors, None, &mut Noise(1)).as_bytes())?;
        out.write_all(self.caption(mode.colors).as_bytes())?;
        if mode.animate {
            write!(out, "\x1b[?25h")?;
        }
        out.flush()
    }

    fn caption(&self, colors: Colors) -> String {
        let name: String = NAME
            .iter()
            .map(|&b| {
                let letter = char::from(b).to_string();
                // The dot of the i is the lamp, as in the logo.
                if b == b'i' {
                    paint(colors, LAMP, &letter)
                } else {
                    paint(colors, CHART_BOLD, &letter)
                }
            })
            .collect();
        format!(
            "\n{MARGIN}{name}  {}\n{MARGIN}{}  {}\n{MARGIN}{}    {}\n\n",
            paint(colors, STEEL, &format!("v{}", self.version)),
            paint(colors, STEEL, "address"),
            paint(colors, CHART, self.address),
            paint(colors, STEEL, "store"),
            paint(colors, CHART, self.store),
        )
    }
}

/// One frame: rows above `scan` are drawn, the scan row glows, rows below flicker.
/// `None` draws them all.
fn frame(colors: Colors, scan: Option<usize>, noise: &mut Noise) -> String {
    let mut bit = 0;
    let mut out = String::new();
    for (row, cells) in ART.iter().enumerate() {
        out.push_str(MARGIN);
        for cell in cells.bytes() {
            let Some(part) = Part::of(cell) else {
                out.push(' ');
                continue;
            };
            let real = name_bit(bit);
            bit += 1;
            let drawn = match scan {
                Some(scan) if row > scan => paint(colors, NOISE, noise.bit()),
                Some(scan) if row == scan => paint(colors, SCAN, real),
                _ => paint(colors, color(part, row), real),
            };
            out.push_str(&drawn);
        }
        out.push('\n');
    }
    out
}

/// Bit `n` of the name, repeated: most significant first, as the letters are written.
fn name_bit(n: usize) -> &'static str {
    let letter = NAME.get(n / 8 % NAME.len()).copied().unwrap_or(0);
    if letter >> (7 - n % 8) & 1 == 1 {
        "1"
    } else {
        "0"
    }
}

/// A colour in 24-bit and its nearest of the 256, and whether it is bold.
#[derive(Clone, Copy)]
struct Color {
    rgb: (u8, u8, u8),
    ansi: u8,
    bold: bool,
}

const LAMP: Color = Color {
    rgb: (244, 165, 28),
    ansi: 214,
    bold: true,
};
const BEAM: Color = Color {
    rgb: (248, 207, 122),
    ansi: 222,
    bold: false,
};
const CHART: Color = Color {
    rgb: (238, 243, 242),
    ansi: 255,
    bold: false,
};
const CHART_BOLD: Color = Color {
    bold: true,
    ..CHART
};
const STEEL: Color = Color {
    rgb: (143, 169, 179),
    ansi: 109,
    bold: false,
};
const SCAN: Color = Color {
    rgb: (127, 243, 255),
    ansi: 123,
    bold: true,
};
const NOISE: Color = Color {
    rgb: (52, 78, 90),
    ansi: 238,
    bold: false,
};

fn color(part: Part, row: usize) -> Color {
    match part {
        Part::Lamp => LAMP,
        Part::Beam => BEAM,
        Part::Above => CHART,
        Part::Water => STEEL,
        Part::Below => {
            // From light steel under the waterline to deep steel at the keel's tip.
            let depth = row.saturating_sub(BELOW);
            let last = ART.len() - 1 - BELOW;
            let mix = |top: u8, bottom: u8| {
                let (top, bottom) = (usize::from(top), usize::from(bottom));
                let value = (top * (last - depth) + bottom * depth) / last;
                u8::try_from(value).unwrap_or(u8::MAX)
            };
            Color {
                rgb: (mix(183, 91), mix(201, 120), mix(207, 133)),
                ansi: [152, 152, 109, 109, 66, 66, 66]
                    .get(depth)
                    .copied()
                    .unwrap_or(66),
                bold: false,
            }
        }
    }
}

fn paint(colors: Colors, color: Color, text: &str) -> String {
    let weight = if color.bold { "1;" } else { "" };
    match colors {
        Colors::Plain => text.to_owned(),
        Colors::Ansi256 => format!("\x1b[{weight}38;5;{}m{text}\x1b[0m", color.ansi),
        Colors::TrueColor => {
            let (r, g, b) = color.rgb;
            format!("\x1b[{weight}38;2;{r};{g};{b}m{text}\x1b[0m")
        }
    }
}

/// Bits that flicker before the scan reaches them (xorshift; no need for better).
struct Noise(u64);

impl Noise {
    fn seeded() -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(7);
        Self(u64::from(now) | 1)
    }

    fn bit(&mut self) -> &'static str {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        if self.0 & 1 == 1 { "1" } else { "0" }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn banner() -> Banner<'static> {
        Banner {
            version: "0.7.0",
            address: "0.0.0.0:8080",
            store: "PostgreSQL",
        }
    }

    fn env(vars: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            vars.iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| (*v).to_owned())
        }
    }

    #[test]
    fn the_bits_spell_the_name() {
        let plain = frame(Colors::Plain, None, &mut Noise(1));
        let bits: Vec<u8> = plain.bytes().filter(|b| *b == b'0' || *b == b'1').collect();
        let letters: Vec<u8> = bits
            .chunks(8)
            .take(bits.len() / 8)
            .map(|byte| byte.iter().fold(0, |acc, b| acc << 1 | (b - b'0')))
            .collect();
        // 177 cells: the name twice, then the start of a third.
        assert_eq!(bits.len(), 177);
        let twice = [NAME, NAME].concat();
        assert_eq!(letters.get(..twice.len()), Some(twice.as_slice()));
        assert!(
            letters
                .get(twice.len()..)
                .is_some_and(|rest| NAME.starts_with(rest))
        );
    }

    #[test]
    fn the_mark_keeps_its_shape() {
        assert!(ART.iter().all(|row| row.len() == 45));
        let plain = frame(Colors::Plain, None, &mut Noise(1));
        let rows: Vec<&str> = plain.lines().collect();
        assert_eq!(rows.len(), ART.len());
        for (row, art) in rows.iter().zip(ART) {
            // Every cell of the mark is a bit, every other one a space.
            let drawn: String = row
                .strip_prefix(MARGIN)
                .unwrap_or_default()
                .chars()
                .map(|c| if c == ' ' { '.' } else { 'x' })
                .collect();
            let wanted: String = art
                .chars()
                .map(|c| if c == '.' { '.' } else { 'x' })
                .collect();
            assert_eq!(drawn, wanted);
        }
        // Lamp, waterline and keel on their rows.
        assert!(ART.first().is_some_and(|r| r.contains('L')));
        assert!(
            ART.get(BELOW - 1)
                .is_some_and(|r| r.contains('W') && !r.contains('A'))
        );
        assert!(ART.last().is_some_and(|r| r.contains('K')));
    }

    #[test]
    fn plain_is_plain_and_colour_is_coloured() {
        let mut out = Vec::new();
        let plain = Mode {
            colors: Colors::Plain,
            animate: false,
        };
        banner().write(&mut out, plain).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(!text.contains('\x1b'));
        assert!(text.contains("lightkeel  v0.7.0"));
        assert!(text.contains("address  0.0.0.0:8080"));
        assert!(text.contains("store    PostgreSQL"));
        assert!(
            text.lines().all(|l| l.chars().count() <= 48),
            "fits 80 columns"
        );

        let mut out = Vec::new();
        let colour = Mode {
            colors: Colors::TrueColor,
            animate: false,
        };
        banner().write(&mut out, colour).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.contains("\x1b[1;38;2;244;165;28m"),
            "the lamp is amber"
        );
        assert!(
            text.contains("\x1b[38;2;91;120;133m"),
            "the keel's tip is deep steel"
        );
    }

    #[test]
    fn the_scan_redraws_in_place_and_ends_on_the_mark() {
        let mut out = Vec::new();
        let mode = Mode {
            colors: Colors::Ansi256,
            animate: true,
        };
        banner().write(&mut out, mode).unwrap();
        let text = String::from_utf8(out).unwrap();
        let up = format!("\x1b[{}A", ART.len());
        assert_eq!(
            text.matches(&up).count(),
            ART.len(),
            "one frame per row, each drawn over"
        );
        let last = text.rsplit(&up).next().unwrap();
        assert_eq!(last, {
            let mut end = frame(Colors::Ansi256, None, &mut Noise(1));
            end.push_str(&banner().caption(Colors::Ansi256));
            end.push_str("\x1b[?25h");
            end
        });
        assert!(
            text.starts_with("\x1b[?25l"),
            "the cursor hides while it draws"
        );
    }

    #[test]
    fn it_shows_only_in_a_terminal_and_when_not_turned_off() {
        let on = |vars| Mode::detect(true, env(vars));
        assert_eq!(Mode::detect(false, env(&[])), None, "not a terminal");
        assert_eq!(on(&[("LIGHTKEEL_BANNER", "off")]), None);
        assert_eq!(on(&[("LIGHTKEEL_BANNER", "0")]), None);
        assert_eq!(on(&[("LOG_FORMAT", "json")]), None);
        assert_eq!(on(&[("TERM", "dumb")]), None);
        assert_eq!(
            on(&[]),
            Some(Mode {
                colors: Colors::Ansi256,
                animate: true
            })
        );
        assert_eq!(
            on(&[("COLORTERM", "truecolor")]),
            Some(Mode {
                colors: Colors::TrueColor,
                animate: true
            })
        );
        assert_eq!(
            on(&[("LIGHTKEEL_BANNER", "static")]),
            Some(Mode {
                colors: Colors::Ansi256,
                animate: false
            })
        );
        assert_eq!(
            on(&[("NO_COLOR", "1")]),
            Some(Mode {
                colors: Colors::Plain,
                animate: false
            })
        );
        assert_eq!(
            on(&[("NO_COLOR", "")]).map(|m| m.colors),
            Some(Colors::Ansi256)
        );
    }
}
