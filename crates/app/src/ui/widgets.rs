use super::{spacing::Spacing, theme};
use eframe::egui::{self, Color32, Pos2, Response, Stroke, Vec2};
use std::sync::Arc;

/// Painted line icons in GNOME's symbolic style: a 16 px box around a
/// centre point, 1.5 px lines, rounded corners. Shapes are written on a
/// 14-unit grid and scaled by [`ICON_SCALE`].
#[derive(Clone, Copy)]
pub enum Icon {
    Search,
    Folder,
    Refresh,
    Chart,
    History,
    Columns,
    Export,
    Copy,
    Panel,
    Play,
    Close,
    Minimize,
    Maximize,
    ArrowUp,
    ArrowDown,
    Bookmark,
    Plus,
    /// A funnel: a filter.
    Filter,
    /// A small table: a summary.
    Table,
    /// Three lines: the main menu.
    Menu,
    /// A hooked arrow pointing left: undo.
    Undo,
    /// A hooked arrow pointing right: redo.
    Redo,
}

const ICON_STROKE: f32 = 1.5;
/// From the 14-unit grid the shapes are written on to GNOME's 16 px icons.
const ICON_SCALE: f32 = 16.0 / 14.0;
/// Corner radius of rectangles inside icons, and of the filled pane in the
/// sidebar icon.
const ICON_CORNER: f32 = 2.5;
const ICON_PANE_CORNER: u8 = 2;
/// Room for the icon in a primary button, before its label.
const PRIMARY_ICON_SLOT: f32 = 20.0;
/// A top-bar divider: its slot's width and the line's height.
const DIVIDER_SIZE: Vec2 = Vec2::new(9.0, 16.0);
/// Where a section's chevron and title sit, from the row's left edge.
const SECTION_CHEVRON_X: f32 = 14.0;
const SECTION_TITLE_X: f32 = 26.0;
/// Gap between a segmented switch's track and its raised chosen option.
const SEGMENT_INSET: f32 = 3.0;
/// Space between the Inspector's edges and its section cards, and below
/// each card.
const CARD_MARGIN: i8 = 8;
const CARD_GAP: i8 = 12;
/// Space inside a section card around its rows.
const CARD_PADDING: egui::Margin = egui::Margin {
    left: 12,
    right: 12,
    top: 6,
    bottom: 8,
};
/// A switch's track, its corner radius (half its height), the gap between
/// the track and the knob, and the widest its label gets before "…".
const SWITCH_SIZE: Vec2 = Vec2::new(36.0, 20.0);
const SWITCH_RADIUS: u8 = 10;
const SWITCH_KNOB_INSET: f32 = 2.5;
const SWITCH_LABEL_WIDTH: f32 = 320.0;
/// An accent swatch in the main menu: its circle and the ring around the
/// chosen one.
const SWATCH_SIZE: f32 = 22.0;
const SWATCH_RADIUS: f32 = 8.0;
/// Width of the label in a "label  value" row.
const DETAIL_LABEL_WIDTH: f32 = 88.0;

/// How often the app redraws while it only waits on background work (a scan,
/// a sort, an export, a profile) with a spinner or progress text to show:
/// 30 frames a second. egui's own spinner asks for every frame, which on a
/// 144 Hz screen kept one core busy for as long as the work ran.
pub const BUSY_REPAINT: std::time::Duration = std::time::Duration::from_millis(33);

/// A loading spinner, drawn as egui's is, `size` points square (the row
/// height when `None`). It asks for its next frame in [`BUSY_REPAINT`], not
/// at once.
pub fn spinner(ui: &mut egui::Ui, size: Option<f32>) -> Response {
    let size = size.unwrap_or_else(|| ui.style().spacing.interact_size.y);
    let (rect, response) = ui.allocate_exact_size(Vec2::splat(size), egui::Sense::hover());
    response.widget_info(|| egui::WidgetInfo::new(egui::WidgetType::ProgressIndicator));
    if ui.is_rect_visible(rect) {
        ui.ctx().request_repaint_after(BUSY_REPAINT);
        let radius = rect.height() / 2.0 - 2.0;
        let time = ui.input(|input| input.time);
        let start = time * std::f64::consts::TAU;
        let end = start + 240_f64.to_radians() * time.sin();
        const POINTS: usize = 20;
        let points = (0..POINTS)
            .map(|index| {
                let angle = egui::emath::lerp(start..=end, index as f64 / POINTS as f64);
                let (sin, cos) = angle.sin_cos();
                rect.center()
                    + radius * egui::vec2(crate::cast::narrow(cos), crate::cast::narrow(sin))
            })
            .collect::<Vec<_>>();
        ui.painter().add(egui::Shape::line(
            points,
            Stroke::new(3.0_f32, theme::accent()),
        ));
    }
    response
}

pub fn icon(ui: &egui::Ui, center: Pos2, glyph: Icon, color: Color32) {
    let painter = ui.painter();
    let stroke = Stroke::new(ICON_STROKE, color);
    let p = |x: f32, y: f32| center + egui::vec2(x, y) * ICON_SCALE;
    let line = |points: &[(f32, f32)]| {
        painter.add(egui::Shape::line(
            points.iter().map(|&(x, y)| p(x, y)).collect(),
            stroke,
        ));
    };
    let rect = |x: f32, y: f32, w: f32, h: f32| {
        painter.rect_stroke(
            egui::Rect::from_min_size(p(x, y), egui::vec2(w, h) * ICON_SCALE),
            ICON_CORNER,
            stroke,
            egui::StrokeKind::Middle,
        );
    };
    match glyph {
        Icon::Search => {
            painter.circle_stroke(p(-1.5, -1.5), 4.5 * ICON_SCALE, stroke);
            line(&[(1.8, 1.8), (6.0, 6.0)]);
        }
        Icon::Folder => line(&[
            (-6.5, -5.0),
            (-6.5, 5.5),
            (6.5, 5.5),
            (6.5, -2.5),
            (0.0, -2.5),
            (-2.0, -5.0),
            (-6.5, -5.0),
        ]),
        Icon::Refresh => {
            let arc = (0..=20)
                .map(|step| {
                    let angle = (20.0 + step as f32 * 15.0).to_radians();
                    p(angle.cos() * 5.5, angle.sin() * 5.5)
                })
                .collect();
            painter.add(egui::Shape::line(arc, stroke));
            line(&[(6.3, -6.5), (6.3, -2.6), (2.4, -2.6)]);
        }
        Icon::Chart => {
            for (x, height) in [(-5.0, 6.0), (0.0, 11.5), (5.0, 8.5)] {
                painter.rect_filled(
                    egui::Rect::from_min_size(
                        p(x - 1.4, 6.0 - height),
                        egui::vec2(2.8, height) * ICON_SCALE,
                    ),
                    1.0,
                    color,
                );
            }
        }
        Icon::History => {
            painter.circle_stroke(center, 6.0 * ICON_SCALE, stroke);
            line(&[(0.0, -3.5), (0.0, 0.0), (2.6, 1.6)]);
        }
        Icon::Columns => {
            rect(-6.5, -5.5, 13.0, 11.0);
            line(&[(-2.2, -5.5), (-2.2, 5.5)]);
            line(&[(2.2, -5.5), (2.2, 5.5)]);
        }
        Icon::Export => {
            line(&[(-6.0, 2.0), (-6.0, 6.0), (6.0, 6.0), (6.0, 2.0)]);
            line(&[(0.0, 2.5), (0.0, -6.5)]);
            line(&[(-3.2, -3.3), (0.0, -6.5), (3.2, -3.3)]);
        }
        Icon::Copy => {
            rect(-6.0, -3.0, 8.5, 9.5);
            line(&[
                (-2.5, -3.0),
                (-2.5, -6.5),
                (6.0, -6.5),
                (6.0, 3.0),
                (2.5, 3.0),
            ]);
        }
        // GNOME's sidebar-show-right: a frame with its right pane filled.
        Icon::Panel => {
            rect(-6.5, -5.5, 13.0, 11.0);
            painter.rect_filled(
                egui::Rect::from_min_max(p(2.0, -5.5), p(6.5, 5.5)),
                egui::CornerRadius {
                    nw: 0,
                    sw: 0,
                    ne: ICON_PANE_CORNER,
                    se: ICON_PANE_CORNER,
                },
                color,
            );
        }
        Icon::Play => {
            painter.add(egui::Shape::convex_polygon(
                vec![p(-3.5, -5.5), p(5.5, 0.0), p(-3.5, 5.5)],
                color,
                Stroke::NONE,
            ));
        }
        // GNOME's window buttons: small and centred; minimize sits low.
        Icon::Close => {
            line(&[(-4.0, -4.0), (4.0, 4.0)]);
            line(&[(4.0, -4.0), (-4.0, 4.0)]);
        }
        Icon::Minimize => line(&[(-4.0, 3.5), (4.0, 3.5)]),
        Icon::Maximize => rect(-4.0, -4.0, 8.0, 8.0),
        Icon::ArrowUp => {
            line(&[(0.0, 5.0), (0.0, -5.0)]);
            line(&[(-3.5, -1.5), (0.0, -5.0), (3.5, -1.5)]);
        }
        Icon::ArrowDown => {
            line(&[(0.0, -5.0), (0.0, 5.0)]);
            line(&[(-3.5, 1.5), (0.0, 5.0), (3.5, 1.5)]);
        }
        Icon::Plus => {
            line(&[(0.0, -5.5), (0.0, 5.5)]);
            line(&[(-5.5, 0.0), (5.5, 0.0)]);
        }
        Icon::Table => {
            line(&[
                (-6.0, -5.0),
                (6.0, -5.0),
                (6.0, 5.0),
                (-6.0, 5.0),
                (-6.0, -5.0),
            ]);
            line(&[(-6.0, -1.5), (6.0, -1.5)]);
            line(&[(-1.5, -5.0), (-1.5, 5.0)]);
        }
        Icon::Filter => line(&[
            (-6.0, -5.0),
            (6.0, -5.0),
            (1.5, 0.5),
            (1.5, 5.5),
            (-1.5, 4.0),
            (-1.5, 0.5),
            (-6.0, -5.0),
        ]),
        Icon::Bookmark => line(&[
            (-4.5, -6.0),
            (4.5, -6.0),
            (4.5, 6.0),
            (0.0, 2.5),
            (-4.5, 6.0),
            (-4.5, -6.0),
        ]),
        Icon::Menu => {
            for y in [-4.5, 0.0, 4.5] {
                line(&[(-6.0, y), (6.0, y)]);
            }
        }
        Icon::Undo | Icon::Redo => {
            // Drawn for undo; redo is its mirror image.
            let side = if matches!(glyph, Icon::Redo) {
                -1.0
            } else {
                1.0
            };
            let mut hook = vec![(-6.0 * side, -2.5), (1.5 * side, -2.5)];
            hook.extend((1..=12).map(|step| {
                let angle = (-90.0 + step as f32 * 15.0).to_radians();
                ((1.5 + angle.cos() * 4.0) * side, 1.5 + angle.sin() * 4.0)
            }));
            hook.push((-3.0 * side, 5.5));
            line(&hook);
            line(&[(-3.0 * side, -5.5), (-6.0 * side, -2.5), (-3.0 * side, 0.5)]);
        }
    }
}

/// The PAVI mark: four planks of a herringbone parquet floor.
pub fn logo(ui: &egui::Ui, center: Pos2, scale: f32) {
    for (side, color) in [
        (-1.0_f32, theme::accent()),
        (1.0_f32, theme::accent().gamma_multiply(0.55)),
    ] {
        for top in [-3.5_f32, 3.0] {
            let p = |x: f32, y: f32| center + egui::vec2(side * x, y) * scale;
            ui.painter().add(egui::Shape::convex_polygon(
                vec![
                    p(7.0, top - 4.0),
                    p(0.6, top),
                    p(0.6, top + 4.0),
                    p(7.0, top),
                ],
                color,
                Stroke::NONE,
            ));
        }
    }
}

fn chevron(ui: &egui::Ui, center: Pos2, down: bool, color: Color32) {
    let points = if down {
        [(-3.5, -1.8), (0.0, 1.8), (3.5, -1.8)]
    } else {
        [(-1.8, -3.5), (1.8, 0.0), (-1.8, 3.5)]
    };
    ui.painter().add(egui::Shape::line(
        points
            .iter()
            .map(|&(x, y)| center + egui::vec2(x, y))
            .collect(),
        Stroke::new(ICON_STROKE, color),
    ));
}

/// One line of text, cut with "…" when wider than `max_width`.
/// `text` laid out on one line, cut with "…" past `max_width`.
pub fn elided(
    ui: &egui::Ui,
    text: &str,
    font: egui::FontId,
    color: Color32,
    max_width: f32,
) -> Arc<egui::Galley> {
    let mut job = egui::text::LayoutJob::simple_singleline(text.to_owned(), font, color);
    job.wrap = egui::text::TextWrapping::truncate_at_width(max_width.max(0.0));
    ui.fonts(|fonts| fonts.layout_job(job))
}

/// Height of a tool button or segmented switch here: the usual
/// `CONTROL_HEIGHT`, or more where the surrounding UI asks for taller
/// controls through `interact_size` (the header bar).
fn control_height(ui: &egui::Ui) -> f32 {
    ui.spacing().interact_size.y.max(theme::CONTROL_HEIGHT)
}

fn tool(
    ui: &mut egui::Ui,
    glyph: Option<Icon>,
    label: &str,
    selected: bool,
    has_menu: bool,
) -> Response {
    const ICON: f32 = 16.0;
    let height = control_height(ui);
    let text = (!label.is_empty()).then(|| elided(ui, label, theme::body(), theme::text(), 240.0));
    let icon_only = text.is_none() && !has_menu;
    let padding = if icon_only {
        (height - ICON) / 2.0
    } else {
        Spacing::Md.px()
    };
    let mut width = padding * 2.0;
    if glyph.is_some() {
        width += ICON;
    }
    if let Some(text) = &text {
        width += text.size().x
            + if glyph.is_some() {
                Spacing::Sm.px()
            } else {
                0.0
            };
    }
    if has_menu {
        width += 14.0;
    }
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, height), egui::Sense::click());
    response.widget_info(|| {
        egui::WidgetInfo::selected(egui::WidgetType::Button, ui.is_enabled(), selected, label)
    });
    let hovered = response.hovered();
    let fill = if selected {
        theme::selected()
    } else if response.is_pointer_button_down_on() {
        theme::header()
    } else if hovered {
        theme::hover()
    } else {
        Color32::TRANSPARENT
    };
    ui.painter().rect_filled(rect, theme::RADIUS, fill);
    let quiet = if selected {
        theme::accent()
    } else if hovered {
        theme::text()
    } else {
        theme::muted()
    };
    let mut x = rect.left() + padding;
    if let Some(glyph) = glyph {
        icon(
            ui,
            egui::pos2(x + ICON / 2.0, rect.center().y),
            glyph,
            quiet,
        );
        x += ICON + Spacing::Sm.px();
    }
    if let Some(text) = text {
        let position = egui::pos2(x, rect.center().y - text.size().y / 2.0);
        ui.painter().galley(position, text, theme::text());
    }
    if has_menu {
        chevron(
            ui,
            egui::pos2(rect.right() - padding - 3.0, rect.center().y),
            true,
            quiet,
        );
    }
    response
}

/// A flat toolbar button: icon, label, or both. `selected` marks a switched-on tool.
pub fn tool_button(
    ui: &mut egui::Ui,
    glyph: Option<Icon>,
    label: &str,
    selected: bool,
) -> Response {
    tool(ui, glyph, label, selected, false)
}

/// A toolbar button that opens a popup below it. Close it with `close_menu`.
pub fn menu(
    ui: &mut egui::Ui,
    id_salt: &str,
    glyph: Option<Icon>,
    label: &str,
    selected: bool,
    width: f32,
    body: impl FnOnce(&mut egui::Ui),
) -> Response {
    let id = egui::Id::new(("menu", id_salt));
    let response = tool(ui, glyph, label, selected, true);
    if response.clicked() {
        ui.memory_mut(|memory| memory.toggle_popup(id));
    }
    egui::popup_below_widget(
        ui,
        id,
        &response,
        egui::PopupCloseBehavior::CloseOnClickOutside,
        |ui| {
            ui.set_width(width);
            ui.spacing_mut().item_spacing = Spacing::Sm.vec(Spacing::Xs);
            body(ui);
        },
    );
    response
}

/// An icon-only button that opens a popup below it, without a chevron: the
/// header bar's main menu. Close it with `close_menu`.
pub fn icon_menu(
    ui: &mut egui::Ui,
    id_salt: &str,
    glyph: Icon,
    width: f32,
    body: impl FnOnce(&mut egui::Ui),
) -> Response {
    let id = egui::Id::new(("menu", id_salt));
    let open = ui.memory(|memory| memory.is_popup_open(id));
    let response = tool(ui, Some(glyph), "", open, false);
    if response.clicked() {
        ui.memory_mut(|memory| memory.toggle_popup(id));
    }
    egui::popup_below_widget(
        ui,
        id,
        &response,
        egui::PopupCloseBehavior::CloseOnClickOutside,
        |ui| {
            ui.set_width(width);
            ui.spacing_mut().item_spacing = Spacing::Sm.vec(Spacing::Xs);
            body(ui);
        },
    );
    response
}

/// Characters of a chip's text; the tooltip has the rest.
const CHIP_CHARS: usize = 48;

/// A rounded chip above the grid: an icon, the text and a ×. Gives whether
/// the text was clicked, and whether the × was. `hover` explains the text,
/// `close_hint` what the × takes away.
pub fn chip(
    ui: &mut egui::Ui,
    glyph: Icon,
    text: &str,
    hover: &str,
    close_hint: &str,
) -> (bool, bool) {
    const ICON: f32 = 16.0;
    let shown = if text.chars().count() > CHIP_CHARS {
        format!("{}…", text.chars().take(CHIP_CHARS).collect::<String>())
    } else {
        text.to_owned()
    };
    let mut clicked = false;
    let mut closed = false;
    egui::Frame::new()
        .fill(theme::hover())
        .corner_radius(theme::CONTROL_HEIGHT / 2.0)
        .inner_margin(egui::Margin {
            left: 6,
            right: 10,
            top: 2,
            bottom: 2,
        })
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = Spacing::Xs.px();
                let (mark, _) = ui.allocate_exact_size(Vec2::splat(ICON), egui::Sense::hover());
                icon(ui, mark.center(), glyph, theme::accent());
                clicked = ui
                    .add(
                        egui::Label::new(egui::RichText::new(shown).font(theme::small()))
                            .sense(egui::Sense::click()),
                    )
                    .on_hover_text(hover)
                    .clicked();
                closed = ui
                    .add(
                        egui::Label::new(
                            egui::RichText::new("×")
                                .font(theme::body())
                                .color(theme::muted()),
                        )
                        .sense(egui::Sense::click()),
                    )
                    .on_hover_text(close_hint)
                    .clicked();
            });
        });
    (clicked, closed)
}

/// A dialog as every PAVI dialog opens: titled, with a close button, centred
/// on the window when it first shows (it can then be moved), its size set by
/// its content. Esc closes it once no text box has focus (the first Esc
/// leaves the text box). Chain `.resizable(true)` and a size for a dialog
/// that shows a table.
pub fn dialog<'open>(
    ctx: &egui::Context,
    title: impl Into<egui::WidgetText>,
    open: &'open mut bool,
) -> egui::Window<'open> {
    if *open
        && ctx.memory(|memory| memory.focused().is_none())
        && ctx.input_mut(|input| input.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
    {
        *open = false;
    }
    egui::Window::new(title)
        .open(open)
        .collapsible(false)
        .resizable(false)
        .pivot(egui::Align2::CENTER_CENTER)
        .default_pos(ctx.screen_rect().center())
}

pub fn close_menu(ui: &egui::Ui) {
    ui.memory_mut(|memory| memory.close_popup());
}

/// A full-width row inside a menu, with an optional right-aligned hint
/// (a shortcut or a folder).
pub fn menu_item(ui: &mut egui::Ui, label: &str, hint: &str) -> Response {
    let (rect, response) = ui.allocate_exact_size(
        egui::vec2(ui.available_width(), theme::CONTROL_HEIGHT),
        egui::Sense::click(),
    );
    response.widget_info(|| {
        egui::WidgetInfo::labeled(egui::WidgetType::Button, ui.is_enabled(), label)
    });
    if response.hovered() {
        ui.painter()
            .rect_filled(rect, theme::RADIUS, theme::hover());
    }
    let inner = rect.shrink2(Spacing::Md.vec(Spacing::None));
    let hint = (!hint.is_empty()).then(|| {
        elided(
            ui,
            hint,
            theme::small(),
            theme::muted(),
            inner.width() * 0.5,
        )
    });
    let hint_width = hint
        .as_ref()
        .map_or(0.0, |hint| hint.size().x + Spacing::Lg.px());
    let text = elided(
        ui,
        label,
        theme::body(),
        theme::text(),
        inner.width() - hint_width,
    );
    ui.painter().galley(
        egui::pos2(inner.left(), rect.center().y - text.size().y / 2.0),
        text,
        theme::text(),
    );
    if let Some(hint) = hint {
        ui.painter().galley(
            egui::pos2(
                inner.right() - hint.size().x,
                rect.center().y - hint.size().y / 2.0,
            ),
            hint,
            theme::muted(),
        );
    }
    response
}

/// A menu row that opens a submenu to its right on hover, for the less
/// used actions of a menu (a column header's Analyze, Number format and
/// Column). The submenu is `width` wide.
pub fn submenu(
    ui: &mut egui::Ui,
    label: &str,
    width: f32,
    add_contents: impl FnOnce(&mut egui::Ui),
) -> Response {
    let previous = ui.spacing().button_padding;
    ui.spacing_mut().button_padding = egui::vec2(
        Spacing::Md.px(),
        (theme::CONTROL_HEIGHT - ui.text_style_height(&egui::TextStyle::Body)) / 2.0,
    );
    let response = ui
        .menu_button(egui::RichText::new(label).font(theme::body()), |ui| {
            ui.set_width(width);
            add_contents(ui);
        })
        .response;
    ui.spacing_mut().button_padding = previous;
    response
}

/// A small muted caption above a group of menu rows.
pub fn menu_caption(ui: &mut egui::Ui, text: &str) {
    ui.add_space(Spacing::Xs.px());
    ui.horizontal(|ui| {
        ui.add_space(Spacing::Md.px());
        ui.label(
            egui::RichText::new(text)
                .font(theme::small())
                .color(theme::muted()),
        );
    });
}

/// A segmented switch. Returns the option that was clicked, if any.
pub fn segmented<T: Copy + PartialEq>(
    ui: &mut egui::Ui,
    current: T,
    options: &[(T, &str, bool)],
) -> Option<T> {
    let texts = options
        .iter()
        .map(|(_, label, _)| elided(ui, label, theme::body(), theme::text(), 160.0))
        .collect::<Vec<_>>();
    let widths = texts
        .iter()
        .map(|text| text.size().x + Spacing::Lg.px() * 2.0)
        .collect::<Vec<_>>();
    let (rect, _) = ui.allocate_exact_size(
        egui::vec2(widths.iter().sum(), control_height(ui)),
        egui::Sense::hover(),
    );
    // GNOME's toggle group: a tinted track, the chosen option raised on it.
    ui.painter()
        .rect_filled(rect, theme::RADIUS, theme::hover());
    ui.painter().rect_stroke(
        rect,
        theme::RADIUS,
        Stroke::new(1.0_f32, theme::input_border()),
        egui::StrokeKind::Inside,
    );
    let mut clicked = None;
    let mut left = rect.left();
    for (index, ((value, label, enabled), text)) in options.iter().zip(texts).enumerate() {
        let segment = egui::Rect::from_min_size(
            egui::pos2(left, rect.top()),
            egui::vec2(widths[index], rect.height()),
        );
        left = segment.right();
        let selected = *value == current;
        let response = ui.interact(
            segment,
            // `unique_id`, not `id`: sibling layouts share an `id`, so two switches
            // in one form would otherwise collide.
            ui.unique_id().with(("segment", index)),
            if *enabled {
                egui::Sense::click()
            } else {
                egui::Sense::hover()
            },
        );
        response.widget_info(|| {
            egui::WidgetInfo::selected(egui::WidgetType::RadioButton, *enabled, selected, *label)
        });
        if selected {
            ui.painter().rect_filled(
                segment.shrink(SEGMENT_INSET),
                theme::RADIUS - 2,
                theme::raised(),
            );
        }
        let color = if *enabled {
            theme::text()
        } else {
            theme::disabled()
        };
        ui.painter().galley_with_override_text_color(
            segment.center() - text.size() / 2.0,
            text,
            color,
        );
        if response.clicked() {
            clicked = Some(*value);
        }
    }
    clicked
}

/// A thin vertical rule between groups of bar controls.
pub fn divider(ui: &mut egui::Ui) {
    let (rect, _) = ui.allocate_exact_size(DIVIDER_SIZE, egui::Sense::hover());
    ui.painter().vline(
        rect.center().x,
        rect.y_range(),
        Stroke::new(1.0_f32, theme::border()),
    );
}

/// Minimize, maximize or close, drawn into the top bar.
pub fn window_button(ui: &mut egui::Ui, glyph: Icon, label: &str, danger: bool) -> Response {
    let (rect, response) = ui.allocate_exact_size(
        egui::vec2(theme::WINDOW_BUTTON_WIDTH, theme::BAR_HEIGHT),
        egui::Sense::click(),
    );
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, label));
    let hovered = response.hovered();
    // GNOME's round window buttons; close turns red under the pointer.
    let (fill, ink) = match (hovered, danger) {
        (true, true) => (theme::close_hover(), theme::on_close_hover()),
        (true, false) => (theme::window_button_hover(), theme::text()),
        (false, _) => (theme::window_button(), theme::text()),
    };
    ui.painter()
        .circle_filled(rect.center(), theme::WINDOW_BUTTON_CIRCLE / 2.0, fill);
    icon(ui, rect.center(), glyph, ink);
    response.on_hover_text(label)
}

/// A round swatch of an accent colour; the chosen one has a ring.
pub fn accent_swatch(ui: &mut egui::Ui, color: Color32, chosen: bool, label: &str) -> Response {
    let (rect, response) = ui.allocate_exact_size(Vec2::splat(SWATCH_SIZE), egui::Sense::click());
    response.widget_info(|| {
        egui::WidgetInfo::selected(
            egui::WidgetType::RadioButton,
            ui.is_enabled(),
            chosen,
            label,
        )
    });
    let painter = ui.painter();
    painter.circle_filled(rect.center(), SWATCH_RADIUS, color);
    if chosen || response.hovered() {
        painter.circle_stroke(
            rect.center(),
            SWATCH_RADIUS + 2.5,
            Stroke::new(
                1.5_f32,
                if chosen {
                    theme::text()
                } else {
                    theme::input_border()
                },
            ),
        );
    }
    response.on_hover_text(label)
}

/// The one filled button per view: the main action.
pub fn primary_button(ui: &mut egui::Ui, glyph: Option<Icon>, label: &str) -> Response {
    let text = elided(ui, label, theme::strong(13.0), theme::on_accent(), 240.0);
    let icon_width = if glyph.is_some() {
        PRIMARY_ICON_SLOT
    } else {
        0.0
    };
    let (rect, response) = ui.allocate_exact_size(
        egui::vec2(
            text.size().x + icon_width + Spacing::Lg.px() * 2.0,
            theme::CONTROL_HEIGHT,
        ),
        egui::Sense::click(),
    );
    response.widget_info(|| {
        egui::WidgetInfo::labeled(egui::WidgetType::Button, ui.is_enabled(), label)
    });
    ui.painter().rect_filled(
        rect,
        theme::RADIUS,
        if response.hovered() {
            theme::accent_fill().gamma_multiply(0.9)
        } else {
            theme::accent_fill()
        },
    );
    let left = rect.left() + Spacing::Lg.px();
    if let Some(glyph) = glyph {
        icon(
            ui,
            egui::pos2(left + 6.0, rect.center().y),
            glyph,
            theme::on_accent(),
        );
    }
    ui.painter().galley(
        egui::pos2(left + icon_width, rect.center().y - text.size().y / 2.0),
        text,
        theme::on_accent(),
    );
    response
}

/// A collapsible Inspector section, as GNOME draws a preferences group: a
/// heading row, then `body` on a rounded card when open.
pub fn section(
    ui: &mut egui::Ui,
    title: &str,
    note: &str,
    default_open: bool,
    body: impl FnOnce(&mut egui::Ui),
) {
    let id = ui.make_persistent_id(("section", title));
    let mut open = ui.data_mut(|data| data.get_temp::<bool>(id).unwrap_or(default_open));
    let (rect, response) = ui.allocate_exact_size(
        egui::vec2(ui.available_width(), theme::SECTION_ROW_HEIGHT),
        egui::Sense::click(),
    );
    response.widget_info(|| {
        egui::WidgetInfo::labeled(egui::WidgetType::CollapsingHeader, ui.is_enabled(), title)
    });
    chevron(
        ui,
        egui::pos2(rect.left() + SECTION_CHEVRON_X, rect.center().y),
        open,
        if response.hovered() {
            theme::text()
        } else {
            theme::muted()
        },
    );
    ui.painter().text(
        egui::pos2(rect.left() + SECTION_TITLE_X, rect.center().y),
        egui::Align2::LEFT_CENTER,
        title,
        theme::strong(12.5),
        theme::text(),
    );
    if !note.is_empty() {
        ui.painter().text(
            egui::pos2(rect.right() - Spacing::Lg.px(), rect.center().y),
            egui::Align2::RIGHT_CENTER,
            note,
            theme::small(),
            theme::muted(),
        );
    }
    if response.clicked() {
        open = !open;
        ui.data_mut(|data| data.insert_temp(id, open));
    }
    if open {
        egui::Frame::new()
            .outer_margin(egui::Margin {
                left: CARD_MARGIN,
                right: CARD_MARGIN,
                top: 0,
                bottom: CARD_GAP,
            })
            .show(ui, |ui| {
                card(ui, |ui| {
                    ui.spacing_mut().item_spacing = Spacing::Sm.vec(Spacing::Xs);
                    ui.spacing_mut().interact_size.y = theme::DETAIL_ROW_HEIGHT;
                    body(ui);
                });
            });
    }
}

/// A rounded card, as GNOME's boxed lists: `card()` fill, a 1 px `border()`,
/// `WINDOW_RADIUS` corners, as wide as the space it is in. Inspector
/// sections and the settings in dialogs sit on these.
pub fn card<R>(ui: &mut egui::Ui, body: impl FnOnce(&mut egui::Ui) -> R) -> R {
    egui::Frame::new()
        .fill(theme::card())
        .stroke(Stroke::new(1.0_f32, theme::border()))
        .corner_radius(theme::WINDOW_RADIUS)
        .inner_margin(CARD_PADDING)
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            body(ui)
        })
        .inner
}

/// An on/off switch with its label, as GNOME draws one: a pill track
/// (`input_border` when off, `switch_on` when on) and a round `on_accent`
/// knob that slides across. Use it for a setting that is on or off; use a
/// checkbox for picking items from a list.
pub fn switch(ui: &mut egui::Ui, on: &mut bool, label: &str) -> Response {
    let enabled = ui.is_enabled();
    let text = elided(
        ui,
        label,
        theme::body(),
        if enabled {
            theme::text()
        } else {
            theme::disabled()
        },
        SWITCH_LABEL_WIDTH,
    );
    let size = egui::vec2(
        SWITCH_SIZE.x + Spacing::Md.px() + text.size().x,
        SWITCH_SIZE.y.max(text.size().y),
    );
    let (rect, mut response) = ui.allocate_exact_size(size, egui::Sense::click());
    if response.clicked() {
        *on = !*on;
        response.mark_changed();
    }
    response.widget_info(|| {
        egui::WidgetInfo::selected(egui::WidgetType::Checkbox, enabled, *on, label)
    });
    let track = egui::Rect::from_min_size(
        egui::pos2(rect.left(), rect.center().y - SWITCH_SIZE.y / 2.0),
        SWITCH_SIZE,
    );
    let how_on = ui.ctx().animate_bool_responsive(response.id, *on);
    let fill = if !enabled {
        theme::disabled()
    } else if *on {
        theme::switch_on()
    } else {
        theme::input_border()
    };
    let painter = ui.painter();
    painter.rect_filled(track, SWITCH_RADIUS, fill);
    let left = track.left() + SWITCH_SIZE.y / 2.0;
    let right = track.right() - SWITCH_SIZE.y / 2.0;
    painter.circle_filled(
        egui::pos2(egui::lerp(left..=right, how_on), track.center().y),
        SWITCH_SIZE.y / 2.0 - SWITCH_KNOB_INSET,
        theme::on_accent(),
    );
    if response.has_focus() {
        painter.rect_stroke(
            track.expand(2.0),
            SWITCH_RADIUS + 2,
            Stroke::new(1.0_f32, theme::accent()),
            egui::StrokeKind::Outside,
        );
    }
    painter.galley(
        egui::pos2(
            track.right() + Spacing::Md.px(),
            rect.center().y - text.size().y / 2.0,
        ),
        text,
        theme::text(),
    );
    response
}

/// A "label  value" row. Long values are cut and shown in full on hover.
pub fn detail(ui: &mut egui::Ui, label: &str, value: impl Into<String>) {
    let value = value.into();
    ui.horizontal(|ui| {
        let (rect, _) = ui.allocate_exact_size(
            egui::vec2(DETAIL_LABEL_WIDTH, theme::DETAIL_ROW_HEIGHT),
            egui::Sense::hover(),
        );
        ui.painter().text(
            rect.left_center(),
            egui::Align2::LEFT_CENTER,
            label,
            theme::body(),
            theme::muted(),
        );
        ui.add(egui::Label::new(&value).truncate())
            .on_hover_text(&value);
    });
}

/// Error text in the one error color.
pub fn error(ui: &mut egui::Ui, text: &str) -> Response {
    ui.label(egui::RichText::new(text).color(theme::error()))
}

/// Centres a short column of content (an empty or loading state) in the free space.
pub fn placeholder(ui: &mut egui::Ui, body: impl FnOnce(&mut egui::Ui)) {
    let area = ui.available_rect_before_wrap();
    let size = Vec2::new(area.width().min(420.0), area.height().min(220.0));
    let rect = egui::Rect::from_center_size(area.center(), size);
    ui.scope_builder(
        egui::UiBuilder::new()
            .max_rect(rect)
            .layout(egui::Layout::top_down(egui::Align::Center)),
        |ui| {
            ui.spacing_mut().item_spacing = Spacing::Md.vec(Spacing::Md);
            body(ui);
        },
    );
}
