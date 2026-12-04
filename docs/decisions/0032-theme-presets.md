# 0032. Theme presets

- Status: accepted
- Date: 2026-12-04
- Amends: 0025 (one GNOME look), DESIGN.md principle 5

## Context
PAVI has one look, GNOME's libadwaita greys (ADR 0025), in dark and light, with ten accents. People who read data for hours ask for other grounds: warm paper, as e-book readers offer; a cooler blue-grey; and high contrast for low vision or bright rooms. GNOME's greys stay the default.

## Decision
- **Four presets,** chosen in the file menu beside Theme and Accent, and saved in the session (`preferences.preset`; an unknown name reads as the default):
  - **GNOME:** libadwaita's greys, as before.
  - **Sepia:** warm paper in light, warm brown-black in dark.
  - **Ocean:** cool blue-white in light, deep blue-grey in dark.
  - **High contrast:** pure white or black grounds, black or white text, and strong outlines.
- **What a preset changes:** the surfaces and their text only: background, stripe, panel, card, header, hover, raised, the window buttons, border, window edge, input outlines, grid lines, text, muted and disabled text, and chart grid lines.
  - **What stays:** the accent (still the user's choice), errors, the success dot, the close button, type labels and chart series. They're the same in every preset.
  - **Modes:** each preset has a dark and a light version, so Dark, Light and System work as before.
- **One set of rules for every combination:** `theme::PALETTES` holds every preset in both modes and every accent, 80 palettes, built at compile time from the base palettes, as the accents already are. Every contrast and chart test runs over all of them: text, muted text, accents, errors and type labels on every surface, outlines, switches, and chart series on the plot.
  - **Light tints are limited:** a light preset's tint can't go far. Colours drawn on its surfaces need them at relative luminance 0.83 or more (white is 1).
- **The light chart series get deeper:** orange, green and lavender sat at 3.5:1 on pure white, so any tinted plot failed. They are now 4.2–4.3:1 on white and keep 3.5:1 down to luminance 0.82. They stay apart under colour blindness (worst-case ΔE 17.7) and aren't pale. The dark series are unchanged.

## Consequences
- Four looks with no change to how anything is drawn: UI code still reads `theme::*` functions, and a preset is a different palette behind them.
- A new surface colour must work in four presets, two modes and ten accents. The tests say which combination fails.
- Light charts are slightly deeper in every preset, GNOME included.
