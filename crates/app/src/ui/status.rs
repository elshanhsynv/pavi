use super::{spacing::Spacing, theme, widgets};
use eframe::egui::{self, Align, Layout, RichText};

/// What the grid shows, on the right of the status bar: its rows (the
/// result's, while filtered or sorted) and columns.
pub struct DatasetSummary {
    pub rows: u64,
    pub columns: usize,
}

/// The selected cell, and how many rows and columns the selection covers.
pub struct SelectionSummary {
    pub row: u64,
    /// Name of the selected cell's column.
    pub column: String,
    pub rows: u64,
    pub columns: usize,
    /// Totals of the selected numbers (ADR 0029): the bar's text and the
    /// tooltip's.
    pub totals: Option<(String, String)>,
}

/// Characters of the selected column's name shown in the status bar.
const COLUMN_NAME_CHARS: usize = 32;
/// Width kept on the right for the selection, the counts and Go to row.
const FACTS_WIDTH: f32 = 440.0;
/// The message never gets narrower than this.
const MESSAGE_MIN_WIDTH: f32 = 60.0;
/// The Go to row box.
const JUMP_BOX_WIDTH: f32 = 96.0;
/// Height of the Go to row box and other controls in the bar.
const STATUS_CONTROL_HEIGHT: f32 = 20.0;
/// The status dot: its box and radius; the spinner that replaces it.
const DOT_BOX: f32 = 8.0;
const DOT_RADIUS: f32 = 3.5;
const SPINNER_SIZE: f32 = 11.0;

pub struct StatusBar<'a> {
    pub status: &'a str,
    pub activity: Option<&'static str>,
    /// How far the running scan has got, from 0 to 1.
    pub progress: Option<f32>,
    pub has_error: bool,
    /// The Grid or SQL view is shown, with rows: the bar shows the
    /// selection and Go to row. The Chart view has neither.
    pub rows_shown: bool,
    pub selection: Option<SelectionSummary>,
    pub dataset: Option<DatasetSummary>,
    pub path: Option<&'a std::path::Path>,
    pub jump_input: &'a mut String,
}

/// A 0–1 fraction as a whole percentage, e.g. "42%".
pub fn percent(fraction: f32) -> String {
    format!("{:.0}%", (fraction.clamp(0.0, 1.0) * 100.0).floor())
}

/// Id of the "go to row" box, so Ctrl+G can focus it.
pub fn jump_box_id() -> egui::Id {
    egui::Id::unique("jump_row")
}

/// Draws the status bar. Returns `true` when the user asked to jump to the typed row.
pub fn show(ui: &mut egui::Ui, status: StatusBar<'_>) -> bool {
    let mut jump = false;
    egui::Panel::bottom("status_bar")
        .exact_size(theme::STATUS_HEIGHT)
        .resizable(false)
        .frame(
            egui::Frame::new()
                .fill(theme::panel())
                .inner_margin(Spacing::Lg.symmetric(Spacing::None)),
        )
        .show(ui, |ui| {
            ui.horizontal_centered(|ui| {
                ui.spacing_mut().item_spacing.x = Spacing::Md.px();
                ui.spacing_mut().interact_size.y = STATUS_CONTROL_HEIGHT;
                let small = |text: String| RichText::new(text).font(theme::small());
                if status.activity.is_some() {
                    widgets::spinner(ui, Some(SPINNER_SIZE));
                } else {
                    let (rect, _) =
                        ui.allocate_exact_size(egui::Vec2::splat(DOT_BOX), egui::Sense::hover());
                    ui.painter().circle_filled(
                        rect.center(),
                        DOT_RADIUS,
                        if status.has_error {
                            theme::error()
                        } else {
                            theme::success()
                        },
                    );
                }
                let message = if status.status.starts_with("Ready:") {
                    status.path.map_or_else(
                        || status.status.to_string(),
                        |path| format!("Loaded {}", parquet_reader::display_path(path).display()),
                    )
                } else {
                    status.status.to_string()
                };
                // "Sorting" next to "Sorting DEP_DELAY …" says the same thing twice.
                if let Some(activity) = status.activity
                    && !message.starts_with(activity)
                {
                    ui.label(small(activity.to_owned()).color(theme::text()));
                }
                if let Some(progress) = status.progress {
                    ui.label(small(percent(progress)).color(theme::text()))
                        .on_hover_text("Share of the file scanned, or of the joins done, so far");
                }
                let right_width = if status.dataset.is_some() {
                    FACTS_WIDTH
                } else {
                    0.0
                };
                ui.allocate_ui_with_layout(
                    egui::vec2(
                        (ui.available_width() - right_width).max(MESSAGE_MIN_WIDTH),
                        theme::STATUS_HEIGHT,
                    ),
                    Layout::left_to_right(Align::Center),
                    |ui| {
                        ui.add(
                            egui::Label::new(small(message.clone()).color(if status.has_error {
                                theme::error()
                            } else {
                                theme::muted()
                            }))
                            .truncate(),
                        )
                        .on_hover_text(&message);
                    },
                );
                let Some(dataset) = status.dataset else {
                    return;
                };
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if status.rows_shown {
                        let response = ui.add(
                            egui::TextEdit::singleline(status.jump_input)
                                .id(jump_box_id())
                                // The width includes the margins.
                                .desired_width(JUMP_BOX_WIDTH + Spacing::Md.px() * 2.0)
                                .font(theme::small())
                                .align(egui::Align2::LEFT_CENTER)
                                // As tall as the bar's other controls, with the
                                // padding every other text box has.
                                .min_size(egui::vec2(
                                    JUMP_BOX_WIDTH + Spacing::Md.px() * 2.0,
                                    STATUS_CONTROL_HEIGHT,
                                ))
                                .margin(Spacing::Md.symmetric(Spacing::None))
                                .hint_text(egui::RichText::new("Go to row").font(theme::small())),
                        );
                        if response.lost_focus()
                            && ui.input(|input| input.key_pressed(egui::Key::Enter))
                        {
                            jump = true;
                        }
                        response.on_hover_text("Type a row number and press Enter (Ctrl+G)");
                        widgets::divider(ui);
                    }
                    for (index, fact) in [
                        format!("{} columns", dataset.columns),
                        format!("{} rows", theme::number(dataset.rows)),
                    ]
                    .into_iter()
                    .enumerate()
                    {
                        if index > 0 {
                            widgets::divider(ui);
                        }
                        ui.label(small(fact).color(theme::muted()));
                    }
                    if let Some(selection) = status.selection.filter(|_| status.rows_shown) {
                        widgets::divider(ui);
                        ui.label(small(describe_selection(&selection)).color(theme::text()))
                            .on_hover_text(&selection.column);
                        if let Some((short, long)) = &selection.totals {
                            widgets::divider(ui);
                            ui.label(small(short.clone()).color(theme::text()))
                                .on_hover_text(long);
                        }
                    }
                });
            });
        });
    jump
}

/// "Row 1,204 · ARR_TIME", and "· 3 × 2 cells" for a range.
pub fn describe_selection(selection: &SelectionSummary) -> String {
    let column = if selection.column.chars().count() > COLUMN_NAME_CHARS {
        let short = selection
            .column
            .chars()
            .take(COLUMN_NAME_CHARS)
            .collect::<String>();
        format!("{short}…")
    } else {
        selection.column.clone()
    };
    let mut text = format!("Row {} · {column}", theme::number(selection.row + 1));
    if selection.rows > 1 || selection.columns > 1 {
        text.push_str(&format!(
            " · {} × {} cells",
            theme::number(selection.rows),
            selection.columns
        ));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::{SelectionSummary, describe_selection};

    #[test]
    fn names_the_selected_column_and_the_range_size() {
        let mut selection = SelectionSummary {
            row: 1_203,
            column: "ARR_TIME".to_owned(),
            rows: 1,
            columns: 1,
            totals: None,
        };
        assert_eq!(describe_selection(&selection), "Row 1,204 · ARR_TIME");
        selection.rows = 3;
        selection.columns = 2;
        assert_eq!(
            describe_selection(&selection),
            "Row 1,204 · ARR_TIME · 3 × 2 cells"
        );
        selection.column = "x".repeat(40);
        assert!(
            describe_selection(&selection).starts_with(&format!("Row 1,204 · {}…", "x".repeat(32)))
        );
    }

    #[test]
    fn formats_scan_progress_as_a_whole_percentage() {
        for (fraction, expected) in [
            (0.0, "0%"),
            (0.004, "0%"),
            (0.425, "42%"),
            (0.999, "99%"),
            (1.0, "100%"),
            (7.0, "100%"),
            (-1.0, "0%"),
        ] {
            assert_eq!(super::percent(fraction), expected);
        }
    }
}
