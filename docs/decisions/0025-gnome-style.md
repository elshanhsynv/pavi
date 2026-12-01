# 0025. PAVI follows GNOME's libadwaita style

- Status: accepted
- Date: 2026-12-01
- Amends: 0010 (the light palette's "warm surfaces and the one oak accent"), DESIGN.md principle 5

## Context
PAVI's look was its own: warm graphite and warm paper surfaces with a single oak accent, small 4 px corners and dense chrome. Users who like GNOME, and apps such as Readest that follow its look, asked for PAVI to feel the same: neutral greys, the GNOME blue accent, rounder corners, roomier bars and dialogs, sidebars of rounded cards.

The data grid is the reason PAVI exists, and GNOME apps are rarely data-dense. A full GNOME density would show far fewer rows.

## Decision
PAVI follows the visual language of GNOME's libadwaita, in steps (one pull request each): colours and corner shapes first, then the header bar, the Inspector as a sidebar, dialogs, type and icons, and accent and theme choices.

- **Colours.** `theme::DARK` and `theme::LIGHT` take libadwaita's neutral greys (dark view `#1d1d20`, chrome `#2e2e32`; light view `#ffffff`, chrome `#ebebed`) and its blue accent. The accent comes in two forms: `accent` for lines and text (lighter in dark, deeper in light, so it stays 4.5:1 on every surface) and `accent_fill` for the primary button (`#1c71d8`, white text at 4.5:1 in both themes). Chart series start with the accent and follow with GNOME's orange, teal, green, red and purple, still held apart under colour blindness. (Later: the dark theme's fifth series is GNOME's yellow 3, `#f6d32d`, in place of a pale pink that read as grey; a test now keeps light series from being pale.) Every contrast test from 0010 and later stays as it was.
- **Shapes.** Controls, menu rows and selected cells round at 6 px (`RADIUS`), windows, popups and menus at 12 px (`WINDOW_RADIUS`), as libadwaita does.
- **Density.** The data grid keeps its 24 px rows and 13 px text. Roomier GNOME spacing applies to the chrome (header bar, sidebar, dialogs) only.
- **Within egui.** PAVI keeps drawing its own window frame. The outer window corners stay square, because rounding them needs a transparent window that egui does not support reliably on Windows. There is no blur.

The oak accent is not dropped for good: a later step adds GNOME's accent colour choice, where an orange close to oak is one of the options.

## Consequences
- The app looks different on first start after the update; nothing else changes (settings, files, the session file).
- `DESIGN.md` principle 5 now reads "neutral greys, one blue accent".
- A colour that needs a fill and a text form gets both (`accent` and `accent_fill`), rather than one value that is a compromise in one of the two roles.
- Screenshots in docs taken before this change show the old palette.
