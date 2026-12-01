//! Point-and-click filters (ADR 0027): the column filter dialog, the chips
//! that show the filter's parts, and filtering by a profile's value.

use super::super::*;
use super::{
    spacing::Spacing,
    theme,
    widgets::{self, Icon},
};
use crate::column_filter::{
    ColumnFilter, ColumnKind, DatePreset, EMPTY_VALUE, MAX_LISTED_VALUES, TextTest, ValueList,
    conjuncts, count_values_plan, single_column, split, without_part,
};

/// Width of the column filter dialog.
const DIALOG_WIDTH: f32 = 380.0;
/// Height of the list of values.
const VALUE_LIST_HEIGHT: f32 = 220.0;
/// Width of a bound or text box.
const BOX_WIDTH: f32 = 130.0;
/// Height of a chip, and of the filter mark before the chips.
const CHIP_HEIGHT: f32 = 20.0;
/// Characters of a filter part shown on its chip; the tooltip has the rest.
const CHIP_CHARS: usize = 48;

impl PaviApp {
    /// Opens the filter dialog for a source column and starts counting its
    /// values, among the rows the other columns' tests let through.
    pub(in crate::app) fn open_column_filter(&mut self, source: usize) {
        let Some(dataset) = &self.dataset else {
            return;
        };
        let schema = dataset.source.schema();
        let Some(field) = schema.fields().get(source) else {
            return;
        };
        let column = field.name().clone();
        let kind = ColumnKind::of(field.data_type());
        let (mine, others) = split(self.active_filter(), &column);
        let values = match (
            &self.runtime,
            count_values_plan(Arc::clone(&dataset.source), source, others),
        ) {
            (Some(runtime), Ok(plan)) => {
                match QueryEngine::new(runtime).execute(&plan, GenerationId(0)) {
                    Ok(execution) => ValueList::Loading(Box::new(execution)),
                    Err(error) => ValueList::Failed(format!("{error:#}")),
                }
            }
            (None, _) => ValueList::Failed("the background runtime is unavailable".to_owned()),
            (_, Err(error)) => ValueList::Failed(format!("{error:#}")),
        };
        self.close_column_filter();
        self.column_filter = Some(ColumnFilter::new(column, kind, values, mine.as_ref()));
    }

    pub(in crate::app) fn close_column_filter(&mut self) {
        if let Some(dialog) = &mut self.column_filter
            && let ValueList::Loading(execution) = &mut dialog.values
        {
            execution.cancel();
        }
        self.column_filter = None;
    }

    /// Takes in the counted values as they arrive.
    pub(in crate::app) fn poll_column_filter(&mut self) {
        let Some(dialog) = &mut self.column_filter else {
            return;
        };
        loop {
            let ValueList::Loading(execution) = &mut dialog.values else {
                return;
            };
            match execution.poll_next_batch() {
                Ok(QueryPoll::Pending) => return,
                Ok(QueryPoll::Batch(batch)) => {
                    if let Err(error) = dialog.take_values(&batch.batch) {
                        dialog.values = ValueList::Failed(format!("{error:#}"));
                        return;
                    }
                }
                Ok(QueryPoll::Finished) => {
                    dialog.finish_values();
                    return;
                }
                Err(error) => {
                    let error = format!("{error:#}");
                    dialog.values = if error.contains("in-memory group budget") {
                        ValueList::TooMany
                    } else {
                        ValueList::Failed(error)
                    };
                    return;
                }
            }
        }
    }

    /// Filters the grid by the dialog's choices on its column and the tests
    /// already made on other columns.
    pub(in crate::app) fn apply_column_filter(&mut self) {
        let Some(column) = self
            .column_filter
            .as_ref()
            .map(|dialog| dialog.column.clone())
        else {
            return;
        };
        let (_, others) = split(self.active_filter(), &column);
        let schema = self.dataset.as_ref().map(|dataset| dataset.source.schema());
        let Some(dialog) = &mut self.column_filter else {
            return;
        };
        let today = chrono::Local::now().date_naive();
        let mine = match dialog.filter(today) {
            Ok(mine) => mine,
            Err(error) => {
                dialog.error = Some(format!("{error:#}"));
                return;
            }
        };
        let combined = match (others, mine) {
            (Some(others), Some(mine)) => Some(others.and(mine)),
            (others, mine) => others.or(mine),
        };
        if let (Some(filter), Some(schema)) = (&combined, &schema)
            && let Err(error) = filter.validate_schema(schema)
        {
            dialog.error = Some(format!("{error:#}"));
            return;
        }
        self.close_column_filter();
        self.set_filter(combined);
    }

    /// Shows the rows `filter` lets through, or every row for `None`, with
    /// its text in the filter box.
    pub(in crate::app) fn set_filter(&mut self, filter: Option<FilterExpr>) {
        self.workspace = Workspace::Grid;
        match filter {
            Some(filter) => {
                let text = filter.to_string();
                self.filter_input.clone_from(&text);
                self.filter_error = None;
                self.start_filter(filter, &text);
            }
            None => self.clear_filter(),
        }
    }

    /// Takes one part out of the filter: a chip's ×.
    pub(in crate::app) fn remove_filter_part(&mut self, index: usize) {
        let Some(active) = self.active_filter().cloned() else {
            return;
        };
        self.set_filter(without_part(&active, index));
    }

    /// Keeps only the rows where `column` holds `value`, on top of the filter
    /// already applied: a profile's frequent value.
    pub(in crate::app) fn filter_to_value(&mut self, column: &str, value: &str) {
        let test = FilterExpr::compare(column, FilterOp::Eq, value);
        let filter = match self.active_filter() {
            Some(active) => active.clone().and(test),
            None => test,
        };
        self.set_filter(Some(filter));
    }

    /// Source columns the active filter tests, for the header's mark.
    pub(in crate::app) fn filtered_columns(&self) -> Vec<String> {
        self.active_filter()
            .map(crate::column_filter::columns_of)
            .unwrap_or_default()
    }

    /// One chip per part of the filter (its top-level `AND`), each with a ×
    /// that takes it out; a chip on one column opens that column's dialog.
    pub(in crate::app) fn show_filter_chips(&mut self, ui: &mut egui::Ui) {
        let Some(active) = self.active_filter().cloned() else {
            return;
        };
        let parts = conjuncts(&active);
        let mut remove = None;
        let mut open = None;
        egui::Frame::new()
            .fill(theme::panel())
            .inner_margin(Spacing::Sm.margin())
            .show(ui, |ui| {
                ui.horizontal_wrapped(|ui| {
                    ui.spacing_mut().item_spacing = Spacing::Sm.vec(Spacing::Xs);
                    let (mark, _) =
                        ui.allocate_exact_size(egui::vec2(18.0, CHIP_HEIGHT), egui::Sense::hover());
                    widgets::icon(ui, mark.center(), Icon::Filter, theme::accent());
                    for (index, part) in parts.iter().enumerate() {
                        let text = part.to_string();
                        let (clicked, closed) = chip(ui, &text);
                        if closed {
                            remove = Some(index);
                        } else if clicked {
                            open = single_column(part);
                        }
                    }
                    if parts.len() > 1
                        && widgets::tool_button(ui, None, "Clear all", false)
                            .on_hover_text("Show every row")
                            .clicked()
                    {
                        remove = Some(usize::MAX);
                    }
                });
            });
        match remove {
            Some(usize::MAX) => self.set_filter(None),
            Some(index) => self.remove_filter_part(index),
            None => {}
        }
        if let Some(column) = open
            && let Some(source) = self
                .dataset
                .as_ref()
                .and_then(|dataset| dataset.column_names.iter().position(|name| *name == column))
        {
            self.open_column_filter(source);
        }
    }

    pub(in crate::app) fn show_column_filter_window(&mut self, ctx: &egui::Context) {
        let Some(dialog) = &mut self.column_filter else {
            return;
        };
        if matches!(dialog.values, ValueList::Loading(_)) {
            ctx.request_repaint_after(widgets::BUSY_REPAINT);
        }
        let mut open = true;
        let mut apply = false;
        let mut clear = false;
        let title = format!("Filter {}", dialog.column);
        egui::Window::new(title)
            .id(egui::Id::new("column_filter"))
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .default_width(DIALOG_WIDTH)
            .show(ctx, |ui| {
                ui.set_width(DIALOG_WIDTH);
                ui.spacing_mut().item_spacing = Spacing::Md.vec(Spacing::Sm);
                if let Some(replaces) = &dialog.replaces {
                    caption(ui, &format!("Replaces: {replaces}"));
                }
                widgets::card(ui, |ui| value_list(ui, dialog));
                if dialog.kind != ColumnKind::Other {
                    widgets::card(ui, |ui| condition(ui, dialog));
                }
                if let Some(error) = &dialog.error {
                    widgets::error(ui, error);
                }
                ui.horizontal(|ui| {
                    if widgets::primary_button(ui, Some(Icon::Filter), "Apply").clicked() {
                        apply = true;
                    }
                    if widgets::tool_button(ui, None, "Clear this column", false)
                        .on_hover_text("Keep every value of this column")
                        .clicked()
                    {
                        clear = true;
                    }
                });
            });
        if clear && let Some(dialog) = &mut self.column_filter {
            dialog.left_out.clear();
            dialog.keep_only = None;
            dialog.low.clear();
            dialog.high.clear();
            dialog.preset = DatePreset::Between;
            dialog.text.clear();
            dialog.replaces = None;
            apply = true;
        }
        if apply {
            self.apply_column_filter();
        } else if !open {
            self.close_column_filter();
        }
    }
}

/// The column's values with their rows, each with a box to keep it.
fn value_list(ui: &mut egui::Ui, dialog: &mut ColumnFilter) {
    let list = match &dialog.values {
        ValueList::Loading(_) => {
            ui.horizontal(|ui| {
                widgets::spinner(ui, Some(12.0));
                caption(ui, "Counting the values…");
            });
            return;
        }
        ValueList::TooMany => {
            caption(
                ui,
                &format!(
                    "This column has more than {} different values, too many to list.",
                    theme::number(u64::try_from(MAX_LISTED_VALUES).unwrap_or(u64::MAX))
                ),
            );
            return;
        }
        ValueList::Failed(error) => {
            widgets::error(ui, &format!("Couldn't list the values: {error}"));
            return;
        }
        ValueList::Loaded(list) => list.clone(),
    };
    ui.horizontal(|ui| {
        ui.add(
            egui::TextEdit::singleline(&mut dialog.search)
                .desired_width(BOX_WIDTH * 1.6)
                .hint_text("Search values"),
        );
        if widgets::tool_button(ui, None, "All", false).clicked() {
            dialog.left_out.clear();
        }
        if widgets::tool_button(ui, None, "None", false).clicked() {
            dialog.left_out = list.iter().map(|(value, _)| value.clone()).collect();
        }
    });
    let search = dialog.search.to_lowercase();
    let shown = list
        .iter()
        .filter(|(value, _)| {
            search.is_empty()
                || value
                    .as_deref()
                    .unwrap_or(EMPTY_VALUE)
                    .to_lowercase()
                    .contains(&search)
        })
        .collect::<Vec<_>>();
    let row_height = theme::CONTROL_HEIGHT;
    egui::ScrollArea::vertical()
        .max_height(VALUE_LIST_HEIGHT)
        .auto_shrink([false, true])
        .show_rows(ui, row_height, shown.len(), |ui, rows| {
            for (value, count) in &shown[rows] {
                ui.horizontal(|ui| {
                    let mut kept = !dialog.left_out.contains(value);
                    let label = value.as_deref().unwrap_or(EMPTY_VALUE);
                    if ui.checkbox(&mut kept, label).changed() {
                        if kept {
                            dialog.left_out.remove(value);
                        } else {
                            dialog.left_out.insert(value.clone());
                        }
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        caption(ui, &theme::number(*count));
                    });
                });
            }
        });
    caption(
        ui,
        &format!(
            "{} of {} values ticked",
            list.len() - dialog.left_out.len().min(list.len()),
            list.len()
        ),
    );
}

/// A range for numbers and dates, presets for dates, a text test for text.
fn condition(ui: &mut egui::Ui, dialog: &mut ColumnFilter) {
    match dialog.kind {
        ColumnKind::Text => {
            if let Some(test) = widgets::segmented(
                ui,
                dialog.text_test,
                &TextTest::ALL.map(|test| (test, test.label(), true)),
            ) {
                dialog.text_test = test;
            }
            ui.add(
                egui::TextEdit::singleline(&mut dialog.text)
                    .desired_width(f32::INFINITY)
                    .hint_text("Text, matching case"),
            );
        }
        ColumnKind::Date | ColumnKind::Timestamp => {
            ui.horizontal_wrapped(|ui| {
                for preset in DatePreset::ALL {
                    if ui
                        .selectable_label(dialog.preset == preset, preset.label())
                        .clicked()
                    {
                        dialog.preset = preset;
                    }
                }
            });
            if dialog.preset == DatePreset::Between {
                bounds(ui, dialog, "2024-01-31");
            }
        }
        ColumnKind::Number => bounds(ui, dialog, "number"),
        ColumnKind::Other => {}
    }
}

/// "From … to …" boxes; either may be empty.
fn bounds(ui: &mut egui::Ui, dialog: &mut ColumnFilter, hint: &str) {
    ui.horizontal(|ui| {
        caption(ui, "From");
        ui.add(
            egui::TextEdit::singleline(&mut dialog.low)
                .desired_width(BOX_WIDTH)
                .hint_text(hint),
        );
        caption(ui, "to");
        ui.add(
            egui::TextEdit::singleline(&mut dialog.high)
                .desired_width(BOX_WIDTH)
                .hint_text(hint),
        );
    });
}

/// A rounded chip with the text and a ×. Gives whether the text was clicked,
/// and whether the × was.
fn chip(ui: &mut egui::Ui, text: &str) -> (bool, bool) {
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
        .inner_margin(egui::Margin::symmetric(10, 2))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = Spacing::Xs.px();
                clicked = ui
                    .add(
                        egui::Label::new(RichText::new(shown).font(theme::small()))
                            .sense(egui::Sense::click()),
                    )
                    .on_hover_text(format!("{text}\nClick to change it"))
                    .clicked();
                closed = ui
                    .add(
                        egui::Label::new(
                            RichText::new("×").font(theme::body()).color(theme::muted()),
                        )
                        .sense(egui::Sense::click()),
                    )
                    .on_hover_text("Take this out of the filter")
                    .clicked();
            });
        });
    (clicked, closed)
}

fn caption(ui: &mut egui::Ui, text: &str) {
    ui.label(
        RichText::new(text)
            .font(theme::small())
            .color(theme::muted()),
    );
}
