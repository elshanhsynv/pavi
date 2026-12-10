//! The chips above the grid: everything the table applies, one chip each,
//! with a × that takes it away (ADR 0027, 0031). Filter parts, the sort,
//! hidden, moved and pinned columns, number formats, and columns added with
//! a formula. Clicking a chip opens the place that changes it.

use super::super::*;
use super::{
    spacing::Spacing,
    theme,
    toolbar::ViewPage,
    widgets::{self, Icon},
};
use crate::column_filter::{conjuncts, single_column};
use crate::session::GridView;
use crate::view::{self, StepKind};

/// What a chip asked for, done once the row is drawn.
enum ChipAction {
    Remove(StepKind),
    RemoveAll,
    OpenFilter(String),
    OpenView(ViewPage),
    DropAdded(usize),
}

/// One chip: its icon, text, tooltip, the ×'s tooltip, and what a click and
/// the × do.
pub(in crate::app) struct Chip {
    glyph: Icon,
    pub(in crate::app) text: String,
    hover: String,
    close_hint: &'static str,
    click: Option<ChipAction>,
    close: ChipAction,
}

impl PaviApp {
    /// The row of chips under the top bar; nothing when the table is shown
    /// as the file is.
    pub(in crate::app) fn show_view_chips(&mut self, ui: &mut egui::Ui) {
        self.refresh_formula_stack();
        let chips = self.view_chips();
        if chips.is_empty() {
            return;
        }
        let mut action = None;
        egui::Frame::new()
            .fill(theme::panel())
            .inner_margin(Spacing::Sm.margin())
            .show(ui, |ui| {
                // The panel fill runs the grid's whole width.
                ui.set_min_width(ui.available_width());
                ui.horizontal_wrapped(|ui| {
                    ui.spacing_mut().item_spacing = Spacing::Sm.vec(Spacing::Xs);
                    for chip in chips.iter() {
                        let (clicked, closed) =
                            widgets::chip(ui, chip.glyph, &chip.text, &chip.hover, chip.close_hint);
                        if closed {
                            action = Some(&chip.close);
                        } else if clicked && chip.click.is_some() {
                            action = chip.click.as_ref();
                        }
                    }
                    if chips.len() > 1
                        && widgets::tool_button(ui, None, "Clear all", false)
                            .on_hover_text("Show the file as it is; Ctrl+Z puts it back")
                            .clicked()
                    {
                        action = Some(&ChipAction::RemoveAll);
                    }
                });
            });
        match action {
            Some(ChipAction::Remove(StepKind::FilterPart(index))) => {
                self.remove_filter_part(*index);
            }
            Some(ChipAction::Remove(kind)) => {
                if let Some(view) = self.grid_view() {
                    self.apply_grid_view(&view::without(&view, *kind));
                    self.status = "Took a step away; Ctrl+Z puts it back".to_owned();
                }
            }
            Some(ChipAction::RemoveAll) => {
                if self.formula.stack.is_some() {
                    self.drop_added_columns(0);
                }
                self.apply_grid_view(&GridView::default());
                self.status = "Took every step away; Ctrl+Z puts them back".to_owned();
            }
            Some(ChipAction::OpenFilter(column)) => {
                if let Some(source) = self
                    .dataset
                    .as_ref()
                    .and_then(|dataset| dataset.column_names.iter().position(|name| name == column))
                {
                    self.open_column_filter(source);
                }
            }
            Some(ChipAction::OpenView(page)) => self.open_view_menu(ui.ctx(), *page),
            Some(ChipAction::DropAdded(from)) => self.drop_added_columns(*from),
            None => {}
        }
    }

    pub(in crate::app) fn view_chips(&self) -> Vec<Chip> {
        let mut chips = Vec::new();
        if let Some(stack) = &self.formula.stack {
            for (index, column) in stack.columns.iter().enumerate() {
                chips.push(Chip {
                    glyph: Icon::Plus,
                    text: column.name.clone(),
                    hover: format!("Added column: {} = {}", column.name, column.formula),
                    close_hint: "Take this column away, and any added after it",
                    click: None,
                    close: ChipAction::DropAdded(index),
                });
            }
        }
        let Some(view) = self.grid_view() else {
            return chips;
        };
        if let Some(active) = self.active_filter() {
            for (index, part) in conjuncts(active).iter().enumerate() {
                let text = part.to_string();
                let column = single_column(part);
                chips.push(Chip {
                    glyph: Icon::Filter,
                    hover: if column.is_some() {
                        format!("{text}\nClick to change it")
                    } else {
                        text.clone()
                    },
                    text,
                    close_hint: "Take this out of the filter",
                    click: column.map(ChipAction::OpenFilter),
                    close: ChipAction::Remove(StepKind::FilterPart(index)),
                });
            }
        }
        for step in view::steps(&view) {
            let (glyph, page) = match step.kind {
                StepKind::FilterPart(_) => continue,
                StepKind::Sort => (
                    if view.sort.first().is_some_and(|key| key.descending) {
                        Icon::ArrowDown
                    } else {
                        Icon::ArrowUp
                    },
                    ViewPage::Sort,
                ),
                StepKind::Hidden | StepKind::Order | StepKind::Pinned => {
                    (Icon::Columns, ViewPage::Columns)
                }
                StepKind::NumberFormats => (Icon::Columns, ViewPage::Steps),
            };
            chips.push(Chip {
                glyph,
                text: view::chip_label(&view, step.kind),
                hover: format!("{}\nClick to change it", step.label),
                close_hint: "Take this away; Ctrl+Z puts it back",
                click: Some(ChipAction::OpenView(page)),
                close: ChipAction::Remove(step.kind),
            });
        }
        chips
    }
}
