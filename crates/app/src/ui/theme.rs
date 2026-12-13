use super::spacing::Spacing;
use crate::session::{Accent, Preset};
use eframe::egui::{self, Color32, FontFamily, FontId, Stroke};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

/// Every colour the UI uses. There are two: [`DARK`] and [`LIGHT`] (ADR 0010),
/// both in GNOME's libadwaita style (ADR 0025).
/// UI code reads them through the functions below, never from a palette
/// directly, so the whole app switches at once.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Palette {
    // Surfaces, deepest to most raised.
    /// Grid body and text inputs.
    pub background: Color32,
    /// Alternate grid rows.
    pub stripe: Color32,
    /// Bars, the Inspector, popups and windows.
    pub panel: Color32,
    /// Cards on the Inspector sidebar: each section's rows grouped on a
    /// raised surface, as GNOME's boxed lists.
    pub card: Color32,
    /// Grid header and resting control fill.
    pub header: Color32,
    /// A control or header under the pointer, and the track of a
    /// segmented switch.
    pub hover: Color32,
    /// The chosen option of a segmented switch, raised above its track.
    pub raised: Color32,
    /// The round minimize, maximize and close buttons, at rest and under
    /// the pointer (close turns `close_hover`).
    pub window_button: Color32,
    pub window_button_hover: Color32,
    /// Panel, popup and window outlines, and dividers.
    pub border: Color32,
    /// The 1 px line around PAVI's own window, where it draws its frame: a
    /// defined edge against any desktop, as GNOME's windows have. At least
    /// 1.5:1 on `panel` and `background` so it shows, and no more.
    pub window_edge: Color32,
    /// Outlines of things to type into or click: text fields, buttons,
    /// checkboxes, dropdowns and segmented switches. At least 3:1 on every
    /// surface, so a field shows where it is (WCAG 1.4.11).
    pub input_border: Color32,
    /// Lines between grid cells.
    pub grid_line: Color32,
    /// Primary text.
    pub text: Color32,
    /// Secondary text, labels and resting icons.
    pub muted: Color32,
    /// Disabled controls and text.
    pub disabled: Color32,
    /// The one accent (GNOME blue) as a line or text: focus, selection
    /// outline, switched-on tools, SQL keywords, the text cursor.
    pub accent: Color32,
    /// The accent as a fill: the primary button. Deeper than `accent` so
    /// `on_accent` stays legible on it in both themes.
    pub accent_fill: Color32,
    /// Text and icons on top of an `accent_fill`, and the knob of a switch.
    pub on_accent: Color32,
    /// The track of a switch that is on. At least 3:1 on every surface; a
    /// switch that is off uses `input_border`.
    pub switch_on: Color32,
    /// Selected rows, cells and switched-on tools.
    pub selected: Color32,
    /// Errors, everywhere.
    pub error: Color32,
    /// The idle "all good" status dot.
    pub success: Color32,
    /// The window close button under the pointer.
    pub close_hover: Color32,
    /// The close icon on a `close_hover` fill: light in both themes, as
    /// Windows draws it.
    pub on_close_hover: Color32,
    /// Integer, float and decimal type labels.
    pub type_number: Color32,
    /// Date, time, timestamp and duration type labels.
    pub type_temporal: Color32,
    /// Boolean type labels.
    pub type_bool: Color32,
    /// Chart series, in order: the first Y column gets the first colour.
    /// The first is `accent`; then GNOME's orange, teal, green, red and
    /// purple, each differing from every other series in lightness too, so
    /// they stay apart for people with colour blindness (a test checks this).
    /// Each is at least 3.5:1 on `background`, the plot's ground.
    pub chart_series: [Color32; 6],
    /// Chart grid lines behind the marks.
    pub chart_grid: Color32,
}

/// GNOME's dark style (libadwaita): neutral greys, the blue accent (ADR 0025).
pub const DARK: Palette = Palette {
    background: Color32::from_rgb(29, 29, 32),
    stripe: Color32::from_rgb(34, 34, 38),
    panel: Color32::from_rgb(46, 46, 50),
    card: Color32::from_rgb(54, 54, 58),
    header: Color32::from_rgb(40, 40, 44),
    hover: Color32::from_rgb(60, 60, 65),
    raised: Color32::from_rgb(85, 85, 91),
    window_button: Color32::from_rgb(60, 60, 65),
    window_button_hover: Color32::from_rgb(77, 77, 83),
    border: Color32::from_rgb(61, 61, 66),
    window_edge: Color32::from_rgb(85, 85, 91),
    input_border: Color32::from_rgb(130, 130, 137),
    grid_line: Color32::from_rgb(42, 42, 46),
    text: Color32::from_rgb(255, 255, 255),
    muted: Color32::from_rgb(166, 166, 173),
    disabled: Color32::from_rgb(110, 110, 117),
    accent: Color32::from_rgb(120, 174, 237),
    accent_fill: Color32::from_rgb(28, 113, 216),
    on_accent: Color32::from_rgb(255, 255, 255),
    switch_on: Color32::from_rgb(53, 132, 228),
    selected: Color32::from_rgb(36, 65, 102),
    error: Color32::from_rgb(255, 123, 99),
    success: Color32::from_rgb(87, 227, 137),
    close_hover: Color32::from_rgb(196, 58, 48),
    on_close_hover: Color32::from_rgb(255, 255, 255),
    type_number: Color32::from_rgb(95, 209, 196),
    type_temporal: Color32::from_rgb(220, 138, 221),
    type_bool: Color32::from_rgb(143, 240, 164),
    chart_series: [
        Color32::from_rgb(120, 174, 237),
        Color32::from_rgb(217, 127, 38),
        Color32::from_rgb(67, 125, 118),
        Color32::from_rgb(70, 216, 101),
        // GNOME's yellow 3: red would join the orange under colour blindness.
        Color32::from_rgb(246, 211, 45),
        Color32::from_rgb(165, 89, 166),
    ],
    chart_grid: Color32::from_rgb(54, 54, 59),
};

/// GNOME's light style (libadwaita): white view, grey chrome, the blue accent.
pub const LIGHT: Palette = Palette {
    background: Color32::from_rgb(255, 255, 255),
    stripe: Color32::from_rgb(246, 246, 247),
    panel: Color32::from_rgb(235, 235, 237),
    card: Color32::from_rgb(255, 255, 255),
    header: Color32::from_rgb(243, 243, 244),
    hover: Color32::from_rgb(220, 220, 223),
    raised: Color32::from_rgb(255, 255, 255),
    window_button: Color32::from_rgb(220, 220, 223),
    window_button_hover: Color32::from_rgb(203, 203, 207),
    border: Color32::from_rgb(212, 212, 216),
    window_edge: Color32::from_rgb(184, 184, 190),
    input_border: Color32::from_rgb(130, 130, 137),
    grid_line: Color32::from_rgb(235, 235, 237),
    text: Color32::from_rgb(46, 46, 51),
    muted: Color32::from_rgb(102, 102, 108),
    disabled: Color32::from_rgb(168, 168, 174),
    accent: Color32::from_rgb(26, 98, 192),
    accent_fill: Color32::from_rgb(28, 113, 216),
    on_accent: Color32::from_rgb(255, 255, 255),
    switch_on: Color32::from_rgb(28, 113, 216),
    selected: Color32::from_rgb(219, 232, 250),
    error: Color32::from_rgb(192, 28, 40),
    success: Color32::from_rgb(38, 162, 105),
    close_hover: Color32::from_rgb(196, 58, 48),
    on_close_hover: Color32::from_rgb(255, 255, 255),
    type_number: Color32::from_rgb(26, 116, 128),
    type_temporal: Color32::from_rgb(129, 61, 156),
    type_bool: Color32::from_rgb(29, 116, 67),
    chart_series: [
        Color32::from_rgb(26, 98, 192),
        // Orange, green and lavender keep 3.5:1 on the tinted plots of the
        // light presets too (ADR 0032), not only on white.
        Color32::from_rgb(189, 99, 33),
        Color32::from_rgb(36, 72, 77),
        Color32::from_rgb(32, 140, 90),
        Color32::from_rgb(174, 25, 36),
        Color32::from_rgb(142, 110, 156),
    ],
    chart_grid: Color32::from_rgb(228, 228, 231),
};

/// The colours that follow the accent the user picks (ADR 0025). Text and
/// icons on `accent_fill` and the switch knob stay `on_accent` (white).
#[derive(Clone, Copy, Debug, PartialEq)]
struct AccentColors {
    accent: Color32,
    accent_fill: Color32,
    switch_on: Color32,
    selected: Color32,
}

const fn with_accent(base: Palette, colors: AccentColors) -> Palette {
    Palette {
        accent: colors.accent,
        accent_fill: colors.accent_fill,
        switch_on: colors.switch_on,
        selected: colors.selected,
        ..base
    }
}

/// [`DARK`] in every accent, in the order of `Accent::ALL`; blue is
/// [`DARK`] itself. Chart series keep their colours whatever the accent.
pub const DARK_ACCENTS: [Palette; 10] = dark_accents(DARK);
/// [`LIGHT`] in every accent, in the order of `Accent::ALL`.
pub const LIGHT_ACCENTS: [Palette; 10] = light_accents(LIGHT);

const fn dark_accents(base: Palette) -> [Palette; 10] {
    [
        // Blue
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(120, 174, 237),
                accent_fill: Color32::from_rgb(28, 113, 216),
                switch_on: Color32::from_rgb(53, 132, 228),
                selected: Color32::from_rgb(36, 65, 102),
            },
        ),
        // Teal
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(40, 175, 199),
                accent_fill: Color32::from_rgb(29, 128, 146),
                switch_on: Color32::from_rgb(33, 144, 164),
                selected: Color32::from_rgb(30, 66, 74),
            },
        ),
        // Green
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(71, 182, 91),
                accent_fill: Color32::from_rgb(52, 132, 66),
                switch_on: Color32::from_rgb(58, 148, 74),
                selected: Color32::from_rgb(38, 67, 45),
            },
        ),
        // Yellow
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(217, 147, 0),
                accent_fill: Color32::from_rgb(158, 107, 0),
                switch_on: Color32::from_rgb(198, 135, 0),
                selected: Color32::from_rgb(84, 63, 22),
            },
        ),
        // Orange
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(255, 122, 39),
                accent_fill: Color32::from_rgb(201, 77, 0),
                switch_on: Color32::from_rgb(237, 91, 0),
                selected: Color32::from_rgb(96, 49, 22),
            },
        ),
        // Red
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(240, 126, 139),
                accent_fill: Color32::from_rgb(228, 31, 54),
                switch_on: Color32::from_rgb(232, 66, 84),
                selected: Color32::from_rgb(93, 34, 43),
            },
        ),
        // Pink
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(222, 132, 176),
                accent_fill: Color32::from_rgb(203, 61, 130),
                switch_on: Color32::from_rgb(213, 97, 153),
                selected: Color32::from_rgb(88, 51, 71),
            },
        ),
        // Purple
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(194, 141, 212),
                accent_fill: Color32::from_rgb(145, 65, 172),
                switch_on: Color32::from_rgb(172, 99, 196),
                selected: Color32::from_rgb(66, 41, 77),
            },
        ),
        // Slate
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(147, 162, 176),
                accent_fill: Color32::from_rgb(100, 119, 137),
                switch_on: Color32::from_rgb(111, 131, 150),
                selected: Color32::from_rgb(55, 62, 70),
            },
        ),
        // Oak
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(226, 168, 92),
                accent_fill: Color32::from_rgb(140, 82, 14),
                switch_on: Color32::from_rgb(184, 119, 42),
                selected: Color32::from_rgb(64, 50, 31),
            },
        ),
    ]
}

const fn light_accents(base: Palette) -> [Palette; 10] {
    [
        // Blue
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(26, 98, 192),
                accent_fill: Color32::from_rgb(28, 113, 216),
                switch_on: Color32::from_rgb(28, 113, 216),
                selected: Color32::from_rgb(219, 232, 250),
            },
        ),
        // Teal
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(26, 115, 131),
                accent_fill: Color32::from_rgb(29, 128, 146),
                switch_on: Color32::from_rgb(29, 128, 146),
                selected: Color32::from_rgb(219, 237, 240),
            },
        ),
        // Green
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(47, 119, 59),
                accent_fill: Color32::from_rgb(52, 132, 66),
                switch_on: Color32::from_rgb(52, 132, 66),
                selected: Color32::from_rgb(223, 238, 226),
            },
        ),
        // Yellow
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(141, 96, 0),
                accent_fill: Color32::from_rgb(158, 107, 0),
                switch_on: Color32::from_rgb(158, 107, 0),
                selected: Color32::from_rgb(246, 236, 214),
            },
        ),
        // Orange
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(181, 69, 0),
                accent_fill: Color32::from_rgb(201, 77, 0),
                switch_on: Color32::from_rgb(201, 77, 0),
                selected: Color32::from_rgb(252, 229, 214),
            },
        ),
        // Red
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(207, 25, 45),
                accent_fill: Color32::from_rgb(228, 31, 54),
                switch_on: Color32::from_rgb(228, 31, 54),
                selected: Color32::from_rgb(251, 221, 225),
            },
        ),
        // Pink
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(187, 50, 116),
                accent_fill: Color32::from_rgb(203, 61, 130),
                switch_on: Color32::from_rgb(203, 61, 130),
                selected: Color32::from_rgb(248, 230, 239),
            },
        ),
        // Purple
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(145, 65, 172),
                accent_fill: Color32::from_rgb(145, 65, 172),
                switch_on: Color32::from_rgb(145, 65, 172),
                selected: Color32::from_rgb(237, 225, 242),
            },
        ),
        // Slate
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(90, 107, 124),
                accent_fill: Color32::from_rgb(100, 119, 137),
                switch_on: Color32::from_rgb(100, 119, 137),
                selected: Color32::from_rgb(232, 235, 238),
            },
        ),
        // Oak
        with_accent(
            base,
            AccentColors {
                accent: Color32::from_rgb(140, 82, 14),
                accent_fill: Color32::from_rgb(140, 82, 14),
                switch_on: Color32::from_rgb(140, 82, 14),
                selected: Color32::from_rgb(244, 224, 194),
            },
        ),
    ]
}

/// A preset's surfaces and their text (ADR 0032): every colour that isn't
/// the accent, an error, a type label or a chart series.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Surfaces {
    background: Color32,
    stripe: Color32,
    panel: Color32,
    card: Color32,
    header: Color32,
    hover: Color32,
    raised: Color32,
    window_button: Color32,
    window_button_hover: Color32,
    border: Color32,
    window_edge: Color32,
    input_border: Color32,
    grid_line: Color32,
    text: Color32,
    muted: Color32,
    disabled: Color32,
    chart_grid: Color32,
}

const fn with_surfaces(base: Palette, surfaces: Surfaces) -> Palette {
    Palette {
        background: surfaces.background,
        stripe: surfaces.stripe,
        panel: surfaces.panel,
        card: surfaces.card,
        header: surfaces.header,
        hover: surfaces.hover,
        raised: surfaces.raised,
        window_button: surfaces.window_button,
        window_button_hover: surfaces.window_button_hover,
        border: surfaces.border,
        window_edge: surfaces.window_edge,
        input_border: surfaces.input_border,
        grid_line: surfaces.grid_line,
        text: surfaces.text,
        muted: surfaces.muted,
        disabled: surfaces.disabled,
        chart_grid: surfaces.chart_grid,
        ..base
    }
}

/// Sepia: warm paper (dark).
const SEPIA_DARK: Surfaces = Surfaces {
    background: Color32::from_rgb(33, 29, 25),
    stripe: Color32::from_rgb(38, 33, 29),
    panel: Color32::from_rgb(50, 43, 37),
    card: Color32::from_rgb(59, 51, 44),
    header: Color32::from_rgb(54, 47, 40),
    hover: Color32::from_rgb(74, 64, 55),
    raised: Color32::from_rgb(87, 76, 65),
    window_button: Color32::from_rgb(74, 64, 55),
    window_button_hover: Color32::from_rgb(90, 78, 67),
    border: Color32::from_rgb(68, 58, 49),
    window_edge: Color32::from_rgb(98, 85, 72),
    input_border: Color32::from_rgb(152, 137, 122),
    grid_line: Color32::from_rgb(50, 43, 37),
    text: Color32::from_rgb(240, 230, 214),
    muted: Color32::from_rgb(189, 174, 152),
    disabled: Color32::from_rgb(110, 98, 85),
    chart_grid: Color32::from_rgb(59, 51, 44),
};

/// Sepia: warm paper (light).
const SEPIA_LIGHT: Surfaces = Surfaces {
    background: Color32::from_rgb(251, 245, 233),
    stripe: Color32::from_rgb(247, 240, 226),
    panel: Color32::from_rgb(245, 238, 223),
    card: Color32::from_rgb(251, 245, 233),
    header: Color32::from_rgb(248, 242, 229),
    hover: Color32::from_rgb(225, 212, 186),
    raised: Color32::from_rgb(252, 247, 236),
    window_button: Color32::from_rgb(225, 212, 186),
    window_button_hover: Color32::from_rgb(210, 195, 166),
    border: Color32::from_rgb(214, 200, 172),
    window_edge: Color32::from_rgb(186, 170, 140),
    input_border: Color32::from_rgb(128, 111, 88),
    grid_line: Color32::from_rgb(237, 226, 203),
    text: Color32::from_rgb(59, 47, 32),
    muted: Color32::from_rgb(106, 90, 68),
    disabled: Color32::from_rgb(170, 156, 132),
    chart_grid: Color32::from_rgb(230, 219, 196),
};

/// Ocean: cool blue-greys (dark).
const OCEAN_DARK: Surfaces = Surfaces {
    background: Color32::from_rgb(24, 29, 38),
    stripe: Color32::from_rgb(29, 35, 45),
    panel: Color32::from_rgb(36, 43, 55),
    card: Color32::from_rgb(44, 52, 66),
    header: Color32::from_rgb(40, 48, 60),
    hover: Color32::from_rgb(56, 66, 82),
    raised: Color32::from_rgb(66, 77, 95),
    window_button: Color32::from_rgb(56, 66, 82),
    window_button_hover: Color32::from_rgb(72, 84, 104),
    border: Color32::from_rgb(52, 61, 76),
    window_edge: Color32::from_rgb(82, 95, 116),
    input_border: Color32::from_rgb(130, 145, 168),
    grid_line: Color32::from_rgb(36, 43, 55),
    text: Color32::from_rgb(229, 236, 244),
    muted: Color32::from_rgb(160, 174, 193),
    disabled: Color32::from_rgb(96, 108, 126),
    chart_grid: Color32::from_rgb(44, 52, 66),
};

/// Ocean: cool blue-greys (light).
const OCEAN_LIGHT: Surfaces = Surfaces {
    background: Color32::from_rgb(247, 250, 253),
    stripe: Color32::from_rgb(241, 245, 250),
    panel: Color32::from_rgb(238, 243, 249),
    card: Color32::from_rgb(247, 250, 253),
    header: Color32::from_rgb(242, 246, 251),
    hover: Color32::from_rgb(214, 225, 237),
    raised: Color32::from_rgb(255, 255, 255),
    window_button: Color32::from_rgb(214, 225, 237),
    window_button_hover: Color32::from_rgb(196, 210, 226),
    border: Color32::from_rgb(204, 216, 230),
    window_edge: Color32::from_rgb(172, 188, 208),
    input_border: Color32::from_rgb(106, 124, 148),
    grid_line: Color32::from_rgb(228, 235, 243),
    text: Color32::from_rgb(30, 41, 56),
    muted: Color32::from_rgb(78, 94, 116),
    disabled: Color32::from_rgb(150, 165, 184),
    chart_grid: Color32::from_rgb(222, 231, 240),
};

/// High contrast: white or black grounds, black or white text (dark).
const HIGH_CONTRAST_DARK: Surfaces = Surfaces {
    background: Color32::from_rgb(0, 0, 0),
    stripe: Color32::from_rgb(16, 16, 16),
    panel: Color32::from_rgb(18, 18, 18),
    card: Color32::from_rgb(26, 26, 26),
    header: Color32::from_rgb(24, 24, 24),
    hover: Color32::from_rgb(52, 52, 52),
    raised: Color32::from_rgb(64, 64, 64),
    window_button: Color32::from_rgb(52, 52, 52),
    window_button_hover: Color32::from_rgb(80, 80, 80),
    border: Color32::from_rgb(128, 128, 128),
    window_edge: Color32::from_rgb(160, 160, 160),
    input_border: Color32::from_rgb(136, 136, 136),
    grid_line: Color32::from_rgb(60, 60, 60),
    text: Color32::from_rgb(255, 255, 255),
    muted: Color32::from_rgb(220, 220, 220),
    disabled: Color32::from_rgb(140, 140, 140),
    chart_grid: Color32::from_rgb(48, 48, 48),
};

/// High contrast: white or black grounds, black or white text (light).
const HIGH_CONTRAST_LIGHT: Surfaces = Surfaces {
    background: Color32::from_rgb(255, 255, 255),
    stripe: Color32::from_rgb(242, 242, 242),
    panel: Color32::from_rgb(240, 240, 240),
    card: Color32::from_rgb(255, 255, 255),
    header: Color32::from_rgb(235, 235, 235),
    hover: Color32::from_rgb(210, 210, 210),
    raised: Color32::from_rgb(255, 255, 255),
    window_button: Color32::from_rgb(210, 210, 210),
    window_button_hover: Color32::from_rgb(190, 190, 190),
    border: Color32::from_rgb(110, 110, 110),
    window_edge: Color32::from_rgb(90, 90, 90),
    input_border: Color32::from_rgb(60, 60, 60),
    grid_line: Color32::from_rgb(200, 200, 200),
    text: Color32::from_rgb(0, 0, 0),
    muted: Color32::from_rgb(40, 40, 40),
    disabled: Color32::from_rgb(120, 120, 120),
    chart_grid: Color32::from_rgb(220, 220, 220),
};

/// Every palette (ADR 0032): by preset in the order of `Preset::ALL`, then
/// dark and light, then accent in the order of `Accent::ALL`. GNOME's is
/// [`DARK_ACCENTS`] and [`LIGHT_ACCENTS`].
pub const PALETTES: [[[Palette; 10]; 2]; 4] = [
    [DARK_ACCENTS, LIGHT_ACCENTS],
    [
        dark_accents(with_surfaces(DARK, SEPIA_DARK)),
        light_accents(with_surfaces(LIGHT, SEPIA_LIGHT)),
    ],
    [
        dark_accents(with_surfaces(DARK, OCEAN_DARK)),
        light_accents(with_surfaces(LIGHT, OCEAN_LIGHT)),
    ],
    [
        dark_accents(with_surfaces(DARK, HIGH_CONTRAST_DARK)),
        light_accents(with_surfaces(LIGHT, HIGH_CONTRAST_LIGHT)),
    ],
];

/// Whether the light palettes are in use, which accent and which preset;
/// set only by [`set_theme`].
static LIGHT_IN_USE: AtomicBool = AtomicBool::new(false);
static ACCENT_IN_USE: AtomicUsize = AtomicUsize::new(0);
static PRESET_IN_USE: AtomicUsize = AtomicUsize::new(0);

/// The palette for a preset, a theme and an accent.
pub fn palette_for(preset: Preset, light: bool, accent: Accent) -> &'static Palette {
    let fallback = if light { &LIGHT } else { &DARK };
    PALETTES
        .get(preset.index())
        .and_then(|modes| modes.get(usize::from(light)))
        .and_then(|accents| accents.get(accent.index()))
        .unwrap_or(fallback)
}

/// The preset in use.
fn preset_in_use() -> Preset {
    Preset::ALL
        .get(PRESET_IN_USE.load(Ordering::Relaxed))
        .copied()
        .unwrap_or_default()
}

/// The palette in use.
pub fn palette() -> &'static Palette {
    let light = LIGHT_IN_USE.load(Ordering::Relaxed);
    let index = ACCENT_IN_USE.load(Ordering::Relaxed);
    let accent = Accent::ALL.get(index).copied().unwrap_or_default();
    palette_for(preset_in_use(), light, accent)
}

/// What an accent looks like in the theme in use: the colour of its swatch
/// in the main menu.
pub fn accent_swatch(accent: Accent) -> Color32 {
    palette_for(
        preset_in_use(),
        LIGHT_IN_USE.load(Ordering::Relaxed),
        accent,
    )
    .switch_on
}

pub fn background() -> Color32 {
    palette().background
}
pub fn stripe() -> Color32 {
    palette().stripe
}
pub fn panel() -> Color32 {
    palette().panel
}
pub fn card() -> Color32 {
    palette().card
}
pub fn header() -> Color32 {
    palette().header
}
pub fn hover() -> Color32 {
    palette().hover
}
pub fn raised() -> Color32 {
    palette().raised
}
pub fn window_button() -> Color32 {
    palette().window_button
}
pub fn window_button_hover() -> Color32 {
    palette().window_button_hover
}
pub fn window_edge() -> Color32 {
    palette().window_edge
}
pub fn border() -> Color32 {
    palette().border
}
pub fn input_border() -> Color32 {
    palette().input_border
}
pub fn grid_line() -> Color32 {
    palette().grid_line
}
pub fn text() -> Color32 {
    palette().text
}
pub fn muted() -> Color32 {
    palette().muted
}
pub fn disabled() -> Color32 {
    palette().disabled
}
pub fn accent() -> Color32 {
    palette().accent
}
pub fn accent_fill() -> Color32 {
    palette().accent_fill
}
pub fn switch_on() -> Color32 {
    palette().switch_on
}
pub fn on_accent() -> Color32 {
    palette().on_accent
}
pub fn selected() -> Color32 {
    palette().selected
}
pub fn error() -> Color32 {
    palette().error
}
pub fn success() -> Color32 {
    palette().success
}
pub fn close_hover() -> Color32 {
    palette().close_hover
}
pub fn on_close_hover() -> Color32 {
    palette().on_close_hover
}
pub fn type_number() -> Color32 {
    palette().type_number
}
pub fn type_temporal() -> Color32 {
    palette().type_temporal
}
pub fn type_bool() -> Color32 {
    palette().type_bool
}

// SQL editor highlighting.
/// SQL keywords (SELECT, WHERE, …).
pub fn sql_keyword() -> Color32 {
    accent()
}
/// Aggregate functions (COUNT, SUM, …).
pub fn sql_function() -> Color32 {
    type_temporal()
}
/// Quoted text.
pub fn sql_string() -> Color32 {
    type_bool()
}
/// Numbers.
pub fn sql_number() -> Color32 {
    type_number()
}
/// Comments, and names that are not columns of the file (often a typo).
pub fn sql_muted() -> Color32 {
    muted()
}

/// Chart series, in order: the first Y column gets the first colour.
pub fn chart_series() -> [Color32; 6] {
    palette().chart_series
}
/// Chart grid lines behind the marks.
pub fn chart_grid() -> Color32 {
    palette().chart_grid
}
/// Bar chart and histogram marks.
pub fn chart_bar() -> Color32 {
    accent()
}

// Widget sizes (not spacing; see `spacing.rs`).
/// The single top bar: GNOME's header bar height.
pub const BAR_HEIGHT: f32 = 46.0;
/// Buttons, switches and the filter box in the header bar.
pub const HEADER_CONTROL_HEIGHT: f32 = 34.0;
/// Height of the tab strip under the top bar.
pub const TAB_BAR_HEIGHT: f32 = 32.0;
/// The status bar.
pub const STATUS_HEIGHT: f32 = 26.0;
/// Buttons, inputs and menu rows.
pub const CONTROL_HEIGHT: f32 = 26.0;
/// Width of the strips along the window edges that resize the window.
pub const RESIZE_BORDER: f32 = 5.0;
/// Corner radius of buttons, inputs, menu rows and selected cells.
pub const RADIUS: u8 = 6;
/// Corner radius of windows, popups and menus.
/// Width of a dialog that holds a form: Filter, Summarize, Add a column,
/// Import options and Preferences.
pub const DIALOG_WIDTH: f32 = 460.0;
pub const WINDOW_RADIUS: u8 = 12;
/// The title row of a collapsible Inspector section.
pub const SECTION_ROW_HEIGHT: f32 = 28.0;
/// "Label  value" rows and list rows in the Inspector.
pub const DETAIL_ROW_HEIGHT: f32 = 20.0;
/// The minimize, maximize and close buttons in the top bar: each takes
/// this much width and draws a circle of `WINDOW_BUTTON_CIRCLE` in it.
pub const WINDOW_BUTTON_WIDTH: f32 = 36.0;
pub const WINDOW_BUTTON_CIRCLE: f32 = 24.0;

/// Font family for semibold text. Always registered by `apply`.
const STRONG_FAMILY: &str = "strong";
/// A system font file larger than this is ignored.
const MAX_FONT_BYTES: u64 = 16 * 1024 * 1024;

/// Body text: grid cells, buttons, labels.
pub fn body() -> FontId {
    FontId::proportional(13.0)
}

/// Small text: type labels, row numbers, status bar.
pub fn small() -> FontId {
    FontId::proportional(11.5)
}

/// Semibold text at `size`: column names, section titles, headings.
pub fn strong(size: f32) -> FontId {
    FontId::new(size, FontFamily::Name(STRONG_FAMILY.into()))
}

/// System text fonts to try on `os` (as `std::env::consts::OS` names it), in
/// order: a regular file and, when the family has one, a semibold or bold
/// file. `env` reads an environment variable.
pub(crate) fn font_files(
    os: &str,
    env: &dyn Fn(&str) -> Option<std::ffi::OsString>,
) -> Vec<(std::path::PathBuf, Option<std::path::PathBuf>)> {
    use std::path::PathBuf;
    let pair = |folder: &str, regular: &str, strong: Option<&str>| {
        let folder = PathBuf::from(folder);
        (
            folder.join(regular),
            strong.map(|strong| folder.join(strong)),
        )
    };
    match os {
        "windows" => env("WINDIR")
            .map(|windows| {
                let fonts = PathBuf::from(windows).join("Fonts");
                vec![(fonts.join("segoeui.ttf"), Some(fonts.join("seguisb.ttf")))]
            })
            .unwrap_or_default(),
        "macos" => vec![
            pair(
                "/System/Library/Fonts/Supplemental",
                "Arial.ttf",
                Some("Arial Bold.ttf"),
            ),
            pair("/Library/Fonts", "Arial.ttf", Some("Arial Bold.ttf")),
        ],
        // Linux and the BSDs: Noto Sans as Debian, Ubuntu, Arch and Fedora
        // install it, then DejaVu Sans, which most desktops have.
        _ => vec![
            pair(
                "/usr/share/fonts/truetype/noto",
                "NotoSans-Regular.ttf",
                Some("NotoSans-SemiBold.ttf"),
            ),
            pair(
                "/usr/share/fonts/noto",
                "NotoSans-Regular.ttf",
                Some("NotoSans-SemiBold.ttf"),
            ),
            pair(
                "/usr/share/fonts/google-noto",
                "NotoSans-Regular.ttf",
                Some("NotoSans-SemiBold.ttf"),
            ),
            // A variable font: its default instance, regular, is what is drawn.
            pair(
                "/usr/share/fonts/google-noto-vf",
                "NotoSans[wght].ttf",
                None,
            ),
            pair(
                "/usr/share/fonts/truetype/dejavu",
                "DejaVuSans.ttf",
                Some("DejaVuSans-Bold.ttf"),
            ),
            pair(
                "/usr/share/fonts/dejavu-sans-fonts",
                "DejaVuSans.ttf",
                Some("DejaVuSans-Bold.ttf"),
            ),
            pair(
                "/usr/share/fonts/TTF",
                "DejaVuSans.ttf",
                Some("DejaVuSans-Bold.ttf"),
            ),
        ],
    }
}

/// Reads one font file. `None` when it is missing, unreadable or larger than
/// [`MAX_FONT_BYTES`].
fn read_font(path: &std::path::Path) -> Option<egui::FontData> {
    let length = std::fs::metadata(path).ok()?.len();
    if length > MAX_FONT_BYTES {
        return None;
    }
    std::fs::read(path).ok().map(egui::FontData::from_owned)
}

/// The first system font family found for this platform: regular, and
/// semibold when there is one. `None` keeps egui's built-in fonts.
fn system_fonts() -> Option<(egui::FontData, Option<egui::FontData>)> {
    let env = |name: &str| std::env::var_os(name);
    font_files(std::env::consts::OS, &env)
        .into_iter()
        .find_map(|(regular, strong)| {
            let regular = read_font(&regular)?;
            Some((regular, strong.as_deref().and_then(read_font)))
        })
}

/// Inter, the face GNOME's own UI font is built on, built into the app so
/// text looks the same on every system (ADR 0025). SIL Open Font License:
/// `assets/fonts/OFL.txt`, shipped beside the binaries in every release.
const INTER_REGULAR: &[u8] = include_bytes!("../../assets/fonts/Inter-Regular.ttf");
const INTER_SEMIBOLD: &[u8] = include_bytes!("../../assets/fonts/Inter-SemiBold.ttf");

/// Inter first, then the system's UI font for the characters Inter lacks
/// (Chinese, Japanese, Korean and other scripts), then egui's own fonts.
fn fonts() -> egui::FontDefinitions {
    let mut fonts = egui::FontDefinitions::default();
    let mut strong = fonts
        .families
        .get(&FontFamily::Proportional)
        .cloned()
        .unwrap_or_default();
    if let Some((regular, semibold)) = system_fonts() {
        fonts.font_data.insert("ui".to_owned(), Arc::new(regular));
        fonts
            .families
            .entry(FontFamily::Proportional)
            .or_default()
            .insert(0, "ui".to_owned());
        strong.insert(0, "ui".to_owned());
        if let Some(semibold) = semibold {
            fonts
                .font_data
                .insert("ui-strong".to_owned(), Arc::new(semibold));
            strong.insert(0, "ui-strong".to_owned());
        }
    }
    fonts.font_data.insert(
        "inter".to_owned(),
        Arc::new(egui::FontData::from_static(INTER_REGULAR)),
    );
    fonts.font_data.insert(
        "inter-strong".to_owned(),
        Arc::new(egui::FontData::from_static(INTER_SEMIBOLD)),
    );
    fonts
        .families
        .entry(FontFamily::Proportional)
        .or_default()
        .insert(0, "inter".to_owned());
    strong.insert(0, "inter-strong".to_owned());
    fonts
        .families
        .insert(FontFamily::Name(STRONG_FAMILY.into()), strong);
    fonts
}

/// Loads the fonts and applies the dark style in blue. Called once, before
/// the first frame; [`set_theme`] switches the palette afterwards.
pub fn apply(ctx: &egui::Context) {
    ctx.set_fonts(fonts());
    set_theme(ctx, false, Accent::Blue, Preset::Gnome);
}

/// Switches every colour to the light (`true`) or dark palette of `preset`
/// in `accent`.
/// The style is written to both of egui's theme slots, so egui following
/// the system theme can't swap in a style PAVI didn't make.
pub fn set_theme(ctx: &egui::Context, light: bool, accent: Accent, preset: Preset) {
    LIGHT_IN_USE.store(light, Ordering::Relaxed);
    ACCENT_IN_USE.store(accent.index(), Ordering::Relaxed);
    PRESET_IN_USE.store(preset.index(), Ordering::Relaxed);
    let style = Arc::new(style(ctx, light, palette_for(preset, light, accent)));
    ctx.set_style_of(egui::Theme::Dark, Arc::clone(&style));
    ctx.set_style_of(egui::Theme::Light, style);
}

fn style(ctx: &egui::Context, light: bool, palette: &Palette) -> egui::Style {
    let mut style = (*ctx.global_style()).clone();
    let mut visuals = if light {
        egui::Visuals::light()
    } else {
        egui::Visuals::dark()
    };
    visuals.panel_fill = palette.panel;
    visuals.window_fill = palette.panel;
    visuals.extreme_bg_color = palette.background;
    visuals.faint_bg_color = palette.stripe;
    visuals.code.bg_color = palette.header;
    visuals.error_fg_color = palette.error;
    visuals.hyperlink_color = palette.accent;
    visuals.window_stroke = Stroke::new(1.0_f32, palette.border);
    visuals.window_corner_radius = egui::CornerRadius::same(WINDOW_RADIUS);
    visuals.menu_corner_radius = egui::CornerRadius::same(WINDOW_RADIUS);
    visuals.selection.bg_fill = palette.selected;
    visuals.selection.stroke = Stroke::new(1.0_f32, palette.accent);
    visuals.text_cursor.stroke = Stroke::new(1.5_f32, palette.accent);

    let widgets = &mut visuals.widgets;
    widgets.noninteractive.bg_fill = palette.panel;
    widgets.noninteractive.weak_bg_fill = palette.panel;
    widgets.noninteractive.bg_stroke = Stroke::new(1.0_f32, palette.border);
    widgets.noninteractive.fg_stroke = Stroke::new(1.0_f32, palette.text);
    widgets.inactive.bg_fill = palette.header;
    widgets.inactive.weak_bg_fill = palette.header;
    widgets.inactive.bg_stroke = Stroke::new(1.0_f32, palette.input_border);
    widgets.inactive.fg_stroke = Stroke::new(1.0_f32, palette.text);
    widgets.hovered.bg_fill = palette.hover;
    widgets.hovered.weak_bg_fill = palette.hover;
    widgets.hovered.bg_stroke = Stroke::new(1.0_f32, palette.muted);
    widgets.hovered.fg_stroke = Stroke::new(1.0_f32, palette.text);
    widgets.active.bg_fill = palette.selected;
    widgets.active.weak_bg_fill = palette.selected;
    widgets.active.bg_stroke = Stroke::new(1.0_f32, palette.accent);
    widgets.active.fg_stroke = Stroke::new(1.0_f32, palette.text);
    widgets.open.bg_fill = palette.hover;
    widgets.open.weak_bg_fill = palette.hover;
    widgets.open.bg_stroke = Stroke::new(1.0_f32, palette.input_border);
    widgets.open.fg_stroke = Stroke::new(1.0_f32, palette.text);
    for widget in [
        &mut widgets.noninteractive,
        &mut widgets.inactive,
        &mut widgets.hovered,
        &mut widgets.active,
        &mut widgets.open,
    ] {
        widget.corner_radius = egui::CornerRadius::same(RADIUS);
        widget.expansion = 0.0;
    }
    style.visuals = visuals;

    style.spacing.item_spacing = Spacing::Sm.vec(Spacing::Sm);
    style.spacing.button_padding = Spacing::Md.vec(Spacing::Xs);
    style.spacing.interact_size.y = CONTROL_HEIGHT;
    style.spacing.window_margin = Spacing::Lg.margin();
    style.spacing.menu_margin = Spacing::Sm.margin();
    style.spacing.scroll = egui::style::ScrollStyle::solid();
    style.spacing.scroll.bar_width = 10.0;
    for text_style in [egui::TextStyle::Body, egui::TextStyle::Button] {
        style.text_styles.insert(text_style, body());
    }
    style.text_styles.insert(egui::TextStyle::Small, small());
    style
        .text_styles
        .insert(egui::TextStyle::Heading, strong(17.0));
    style
        .text_styles
        .insert(egui::TextStyle::Monospace, FontId::monospace(12.5));
    style
}

pub fn number(value: u64) -> String {
    let digits = value.to_string();
    let mut result = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            result.push(',');
        }
        result.push(digit);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_dataset_counts() {
        for (value, expected) in [
            (0, "0"),
            (999, "999"),
            (1000, "1,000"),
            (1_000_000_000, "1,000,000,000"),
            (u64::MAX, "18,446,744,073,709,551,615"),
        ] {
            assert_eq!(super::number(value), expected);
        }
    }

    /// WCAG relative luminance contrast between two colours.
    fn contrast(a: Color32, b: Color32) -> f32 {
        let luminance = |color: Color32| {
            let channel = |value: u8| {
                let value = f32::from(value) / 255.0;
                if value <= 0.039_28 {
                    value / 12.92
                } else {
                    ((value + 0.055) / 1.055).powf(2.4)
                }
            };
            0.2126 * channel(color.r()) + 0.7152 * channel(color.g()) + 0.0722 * channel(color.b())
        };
        let (light, dark) = {
            let (a, b) = (luminance(a), luminance(b));
            if a > b { (a, b) } else { (b, a) }
        };
        (light + 0.05) / (dark + 0.05)
    }

    #[test]
    fn both_palettes_keep_text_legible() {
        for palette in PALETTES.iter().flatten().flatten() {
            for surface in [
                palette.background,
                palette.stripe,
                palette.panel,
                palette.header,
                palette.card,
            ] {
                // Body text: WCAG AA for normal text.
                assert!(contrast(palette.text, surface) >= 7.0);
                // Labels, type names, SQL keywords and errors are small text too.
                for color in [
                    palette.muted,
                    palette.accent,
                    palette.error,
                    palette.type_number,
                    palette.type_temporal,
                    palette.type_bool,
                ] {
                    assert!(
                        contrast(color, surface) >= 4.5,
                        "{color:?} on {surface:?}: {:.2}",
                        contrast(color, surface)
                    );
                }
                // A switch that is on: its track shows where it is.
                assert!(
                    contrast(palette.switch_on, surface) >= 3.0,
                    "switch_on on {surface:?}: {:.2}",
                    contrast(palette.switch_on, surface)
                );
                // Control outlines: WCAG 1.4.11 non-text contrast.
                assert!(
                    contrast(palette.input_border, surface) >= 3.0,
                    "input_border on {surface:?}: {:.2}",
                    contrast(palette.input_border, surface)
                );
            }
            assert!(contrast(palette.on_accent, palette.accent_fill) >= 4.5);
            assert!(contrast(palette.on_close_hover, palette.close_hover) >= 4.5);
            // The window edge shows against the window it surrounds.
            for surface in [palette.panel, palette.background] {
                assert!(contrast(palette.window_edge, surface) >= 1.5);
            }
            // A switch's knob on its track, off and on.
            for track in [palette.input_border, palette.switch_on] {
                assert!(contrast(palette.on_accent, track) >= 3.0);
            }
            assert!(contrast(palette.text, palette.selected) >= 4.5);
            // Segmented switch labels, on the chosen option and on the track.
            assert!(contrast(palette.text, palette.raised) >= 4.5);
            assert!(contrast(palette.text, palette.hover) >= 4.5);
            // Window button icons on their circles.
            for circle in [palette.window_button, palette.window_button_hover] {
                assert!(contrast(palette.text, circle) >= 4.5);
            }
        }
    }

    /// How colour is seen with normal vision, then with full protanopia,
    /// deuteranopia and tritanopia (Machado, Oliveira and Fernandes 2009).
    const SIGHTS: [[[f32; 3]; 3]; 4] = [
        [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]],
        [
            [0.152_286, 1.052_583, -0.204_868],
            [0.114_503, 0.786_281, 0.099_216],
            [-0.003_882, -0.048_116, 1.051_998],
        ],
        [
            [0.367_322, 0.860_646, -0.227_968],
            [0.280_085, 0.672_501, 0.047_413],
            [-0.011_820, 0.042_940, 0.968_881],
        ],
        [
            [1.255_528, -0.076_749, -0.178_779],
            [-0.078_411, 0.930_809, 0.147_602],
            [0.004_733, 0.691_367, 0.303_900],
        ],
    ];

    /// `color` in CIELAB as seen through `sight`.
    fn seen(color: Color32, sight: &[[f32; 3]; 3]) -> [f32; 3] {
        let linear = |color: Color32| {
            [color.r(), color.g(), color.b()].map(|value| {
                let value = f32::from(value) / 255.0;
                if value <= 0.040_45 {
                    value / 12.92
                } else {
                    ((value + 0.055) / 1.055).powf(2.4)
                }
            })
        };
        let lab = |rgb: [f32; 3]| {
            let [r, g, b] = rgb.map(|value| value.clamp(0.0, 1.0));
            let f = |t: f32| {
                if t > 0.008_856 {
                    t.cbrt()
                } else {
                    7.787 * t + 16.0 / 116.0
                }
            };
            let x = f((0.4124 * r + 0.3576 * g + 0.1805 * b) / 0.950_47);
            let y = f(0.2126 * r + 0.7152 * g + 0.0722 * b);
            let z = f((0.0193 * r + 0.1192 * g + 0.9505 * b) / 1.088_83);
            [116.0 * y - 16.0, 500.0 * (x - y), 200.0 * (y - z)]
        };
        let rgb = linear(color);
        lab(sight.map(|row| row[0] * rgb[0] + row[1] * rgb[1] + row[2] * rgb[2]))
    }

    /// Colour difference (CIE76 ΔE) between `a` and `b` with each kind of
    /// sight in [`SIGHTS`]: the smallest.
    fn worst_case_difference(a: Color32, b: Color32) -> f32 {
        SIGHTS
            .iter()
            .map(|sight| {
                let (a, b) = (seen(a, sight), seen(b, sight));
                ((a[0] - b[0]).powi(2) + (a[1] - b[1]).powi(2) + (a[2] - b[2]).powi(2)).sqrt()
            })
            .fold(f32::INFINITY, f32::min)
    }

    #[test]
    fn blue_is_the_base_palette_and_every_accent_differs() {
        assert_eq!(DARK_ACCENTS[0], DARK);
        assert_eq!(LIGHT_ACCENTS[0], LIGHT);
        for table in [&DARK_ACCENTS, &LIGHT_ACCENTS] {
            for (index, palette) in table.iter().enumerate() {
                // Only the accent colours change; chart series stay.
                assert_eq!(palette.background, table[0].background);
                assert_eq!(palette.chart_series, table[0].chart_series);
                for other in table.iter().skip(index + 1) {
                    assert_ne!(palette.accent, other.accent);
                }
            }
        }
    }

    #[test]
    fn presets_change_only_surfaces_and_text() {
        assert_eq!(
            PALETTES[Preset::Gnome.index()],
            [DARK_ACCENTS, LIGHT_ACCENTS]
        );
        for (preset, modes) in PALETTES.iter().enumerate() {
            for (mode, accents) in modes.iter().enumerate() {
                for (index, palette) in accents.iter().enumerate() {
                    let gnome = PALETTES[0][mode][index];
                    // The accent, errors, type labels and chart series stay.
                    assert_eq!(
                        (
                            palette.accent,
                            palette.selected,
                            palette.error,
                            palette.type_number
                        ),
                        (gnome.accent, gnome.selected, gnome.error, gnome.type_number),
                        "preset {preset}, mode {mode}, accent {index}"
                    );
                    assert_eq!(palette.chart_series, gnome.chart_series);
                    if preset > 0 {
                        // Its own grounds or text (high contrast keeps white).
                        assert!(
                            palette.panel != gnome.panel || palette.text != gnome.text,
                            "preset {preset} looks like GNOME"
                        );
                    }
                }
            }
        }
        for preset in Preset::ALL {
            assert_eq!(
                palette_for(preset, true, Accent::Oak),
                &PALETTES[preset.index()][1][Accent::Oak.index()]
            );
        }
    }

    #[test]
    fn chart_series_stay_apart() {
        for palette in PALETTES.iter().flatten().flatten() {
            let series = palette.chart_series;
            for (index, color) in series.iter().enumerate() {
                // Marks on the plot: WCAG 1.4.11 non-text contrast, with room.
                assert!(
                    contrast(*color, palette.background) >= 3.5,
                    "series {index} on the plot: {:.2}",
                    contrast(*color, palette.background)
                );
                // Not pale: a light series has colour enough to read as its
                // hue, not as a grey (CIELAB lightness and chroma).
                let [lightness, a, b] = seen(*color, &SIGHTS[0]);
                let chroma = a.hypot(b);
                assert!(
                    lightness < 65.0 || chroma >= 30.0,
                    "series {index} is pale: L* {lightness:.0}, chroma {chroma:.0}"
                );
                for (other_index, other) in series.iter().enumerate().skip(index + 1) {
                    // Told apart with every kind of colour blindness.
                    let difference = worst_case_difference(*color, *other);
                    assert!(
                        difference >= 15.0,
                        "series {index} and {other_index}: ΔE {difference:.1}"
                    );
                }
            }
        }
    }

    #[test]
    fn lists_system_fonts_for_each_platform() {
        let windows = |name: &str| (name == "WINDIR").then(|| "C:\\Windows".into());
        let files = font_files("windows", &windows);
        assert_eq!(files.len(), 1);
        assert!(
            files[0].0.ends_with("Fonts/segoeui.ttf") || files[0].0.ends_with("Fonts\\segoeui.ttf")
        );
        assert!(font_files("windows", &|_| None).is_empty());
        let none = |_: &str| None;
        assert!(font_files("macos", &none)[0].0.ends_with("Arial.ttf"));
        let linux = font_files("linux", &none);
        assert!(
            linux
                .iter()
                .all(|(regular, _)| regular.is_absolute() || regular.starts_with("/"))
        );
        assert!(
            linux
                .iter()
                .any(|(regular, _)| regular.ends_with("DejaVuSans.ttf"))
        );
        assert_eq!(font_files("freebsd", &none), linux);
    }

    #[test]
    fn inter_comes_first_with_the_system_font_behind_it() {
        let fonts = fonts();
        let first = |family: &FontFamily| {
            fonts
                .families
                .get(family)
                .and_then(|names| names.first())
                .cloned()
        };
        assert_eq!(first(&FontFamily::Proportional).as_deref(), Some("inter"));
        assert_eq!(
            first(&FontFamily::Name(STRONG_FAMILY.into())).as_deref(),
            Some("inter-strong")
        );
        // The bundled files are the real fonts, not placeholders.
        for bytes in [INTER_REGULAR, INTER_SEMIBOLD] {
            assert_eq!(bytes.get(..4), Some(&[0, 1, 0, 0][..]));
            assert!(bytes.len() > 100_000);
        }
    }

    #[test]
    fn the_fonts_found_here_lay_out_text() {
        // Whatever this machine has (or the built-in fonts) must draw both families.
        let ctx = egui::Context::default();
        apply(&ctx);
        ctx.run_ui(egui::RawInput::default(), |ui| {
            egui::CentralPanel::default().show(ui, |ui| {
                ui.label("Regular text");
                ui.label(egui::RichText::new("Semibold").font(strong(13.0)));
            });
        })
        .drop_without_applying_deltas();
    }
}
