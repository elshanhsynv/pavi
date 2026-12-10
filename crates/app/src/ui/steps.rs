//! The Steps page of the View menu (ADR 0031): undo and redo, the steps applied to the grid's
//! view with a × each, and views saved under a name.

use std::collections::BTreeSet;

use super::super::*;
use super::{
    spacing::Spacing,
    widgets::{self, Icon},
};
use crate::session::{GridView, MAX_LAYOUT_COLUMNS, SavedNumberFormat, SavedSortKey};
use crate::view::{StepKind, steps, without};

/// Width of the View menu, set by its Steps page.
pub(super) const STEPS_MENU_WIDTH: f32 = 380.0;
/// Height the saved views scroll within.
const SAVED_VIEWS_HEIGHT: f32 = 240.0;
/// Room the name box leaves for the Save button.
const SAVE_BUTTON_ROOM: f32 = 110.0;

/// What was chosen in the Steps menu, done once it has been drawn.
enum StepAction {
    Undo,
    Redo,
    Remove(StepKind),
    RemoveAll,
    Save,
    Apply(usize),
    AskDelete(String),
    KeepSaved,
    Delete(usize),
}

impl PaviApp {
    /// What the grid shows of the open file, by column name: `None` without a
    /// file, or for a SQL result, which is not a step.
    pub(in crate::app) fn grid_view(&self) -> Option<GridView> {
        let dataset = self.dataset.as_ref()?;
        if self
            .filtered
            .as_ref()
            .is_some_and(|filtered| filtered.kind == QueryKind::Sql)
        {
            return None;
        }
        let names = &dataset.column_names;
        let name = |source: &usize| names.get(*source).cloned();
        let layout = &self.column_layout;
        let file_order = layout.order().iter().copied().eq(0..names.len());
        Some(GridView {
            filter: self
                .active_filter()
                .map(ToString::to_string)
                .unwrap_or_default(),
            sort: self
                .sort_keys()
                .iter()
                .filter_map(|key| {
                    Some(SavedSortKey {
                        column: name(&key.column)?,
                        descending: key.direction == SortDirection::Descending,
                    })
                })
                .collect(),
            // Very wide files keep no order, as their layouts aren't saved.
            order: if file_order || names.len() > MAX_LAYOUT_COLUMNS {
                Vec::new()
            } else {
                layout.order().iter().filter_map(name).collect()
            },
            hidden: layout.hidden().iter().filter_map(name).collect(),
            pinned: layout.pinned(),
            number_formats: layout
                .number_formats()
                .iter()
                .filter_map(|(source, format)| {
                    Some((
                        name(source)?,
                        SavedNumberFormat {
                            decimals: format.decimals,
                            thousands: format.thousands,
                        },
                    ))
                })
                .collect(),
        })
    }

    /// What the grid and its columns are now: it changes whenever the view
    /// may have.
    fn view_key(&self) -> (u64, u64) {
        (self.grid.generation.0, self.column_layout.revision())
    }

    /// Takes the grid's view into the tab's history after the grid or its
    /// columns changed: each change is a step Undo goes back over.
    pub(in crate::app) fn observe_view(&mut self) {
        let key = self.view_key();
        if self.view_history.changed(key) {
            let view = self.grid_view();
            self.view_history.observe(view);
        }
    }

    /// The view shown after an undo or redo, which is not a new step.
    fn settle_view(&mut self) {
        let view = self.grid_view();
        let key = self.view_key();
        self.view_history.settle(view, key);
    }

    /// Whether Undo has somewhere to go: a view before this one, or, from a
    /// SQL result, the grid's view.
    pub(in crate::app) fn can_undo_view(&self) -> bool {
        self.view_history.undo_label().is_some()
            || (self.dataset.is_some()
                && self.grid_view().is_none()
                && self.view_history.current().is_some())
    }

    /// Goes back one step; from a SQL result, back to the grid's view.
    pub(in crate::app) fn undo_view(&mut self) {
        if self.dataset.is_some() && self.grid_view().is_none() {
            if let Some(view) = self.view_history.current().cloned() {
                self.apply_grid_view(&view);
                self.settle_view();
                self.status = "Back to the grid's view".to_owned();
            }
            return;
        }
        let label = self.view_history.undo_label();
        match self.view_history.undo() {
            Some(view) => {
                self.apply_grid_view(&view);
                self.settle_view();
                self.status = format!("Undid {}", label.unwrap_or_default());
            }
            None => self.status = "Nothing to undo".to_owned(),
        }
    }

    /// Goes forward again over a step undone.
    pub(in crate::app) fn redo_view(&mut self) {
        if self.grid_view().is_none() {
            return;
        }
        let label = self.view_history.redo_label();
        match self.view_history.redo() {
            Some(view) => {
                self.apply_grid_view(&view);
                self.settle_view();
                self.status = format!("Redid {}", label.unwrap_or_default());
            }
            None => self.status = "Nothing to redo".to_owned(),
        }
    }

    /// Shows `view` on the open file: its columns at once, then its filter
    /// and sort, read again only when they differ from what is shown. Columns
    /// the file doesn't have are passed over. Returns how many of the view's
    /// columns the file doesn't have.
    pub(in crate::app) fn apply_grid_view(&mut self, view: &GridView) -> usize {
        let Some(names) = self
            .dataset
            .as_ref()
            .map(|dataset| dataset.column_names.clone())
        else {
            return 0;
        };
        let shown = self.grid_view();
        self.workspace = Workspace::Grid;
        let index = |name: &str| names.iter().position(|column| column == name);
        let mut missing = BTreeSet::new();
        let mut find = |name: &String| {
            let found = index(name);
            if found.is_none() {
                missing.insert(name.clone());
            }
            found
        };

        let mut seen = BTreeSet::new();
        let mut order = view
            .order
            .iter()
            .filter_map(&mut find)
            .filter(|source| seen.insert(*source))
            .collect::<Vec<_>>();
        order.extend((0..names.len()).filter(|source| !seen.contains(source)));
        let hidden = view.hidden.iter().filter_map(&mut find).collect();
        let widths = (0..names.len())
            .map(|source| self.column_layout.width(source, INITIAL_COLUMN_WIDTH))
            .collect();
        self.column_layout.restore(order, hidden, widths);
        self.column_layout.set_pinned(view.pinned);
        let formatted = self
            .column_layout
            .number_formats()
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for source in formatted {
            self.column_layout
                .set_number_format(source, parquet_reader::NumberFormat::default());
        }
        for (name, format) in &view.number_formats {
            if let Some(source) = find(name) {
                self.column_layout.set_number_format(
                    source,
                    parquet_reader::NumberFormat {
                        decimals: format.decimals,
                        thousands: format.thousands,
                    },
                );
            }
        }
        let keys = view
            .sort
            .iter()
            .filter_map(|key| {
                let column = find(&key.column)?;
                let direction = if key.descending {
                    SortDirection::Descending
                } else {
                    SortDirection::Ascending
                };
                Some(SortSpec::new(column, direction, NullOrder::Last))
            })
            .take(MAX_SORT_KEYS)
            .collect::<Vec<_>>();
        self.apply_column_layout_change();

        let same_filter = shown
            .as_ref()
            .is_some_and(|shown| shown.filter == view.filter);
        let same_sort = shown.as_ref().is_some_and(|shown| shown.sort == view.sort);
        if !same_filter {
            if view.filter.trim().is_empty() {
                self.filter_input.clear();
                self.filter_error = None;
                self.show_file_rows();
            } else {
                self.filter_input.clone_from(&view.filter);
                // The view's own sort, in the same scan; none means file order.
                self.apply_filter_sorted(keys);
                return missing.len();
            }
            if !keys.is_empty() {
                self.apply_sort(keys);
            }
        } else if !same_sort {
            if keys.is_empty() {
                self.clear_sort();
            } else {
                self.apply_sort(keys);
            }
        }
        missing.len()
    }

    /// Every row of the file in file order, whatever the grid showed.
    fn show_file_rows(&mut self) {
        if self.filtered.is_none() {
            return;
        }
        self.cancel_filter();
        self.cancel_page_work();
        let generation = self.grid.reset();
        if let Some(dataset) = &self.dataset {
            self.grid.ready(
                dataset.source.row_count(),
                self.column_layout.visible().len(),
            );
        } else {
            self.grid.generation = generation;
        }
        self.refresh_grid_columns();
        self.persist_session();
    }

    /// Saves the grid's view under the name typed in the Steps menu.
    pub(in crate::app) fn save_grid_view(&mut self) {
        let Some(view) = self.grid_view() else {
            self.status = "A SQL result is shown; go back to the grid to save its view".to_owned();
            return;
        };
        match self.session.save_view(&self.saved_view_name, &view) {
            Ok(name) => {
                self.saved_view_name.clear();
                self.status = format!("Saved the view \"{name}\"");
                self.persist_session();
            }
            Err(reason) => self.status = reason,
        }
    }

    /// Shows the saved view at `index`, as a new step.
    pub(in crate::app) fn apply_saved_view(&mut self, index: usize) {
        let Some(saved) = self.session.saved_views.get(index).cloned() else {
            return;
        };
        let missing = self.apply_grid_view(&saved.view);
        if self.filter_error.is_some() {
            return;
        }
        // The rows it reads say which view they are for.
        if let Some(filtered) = &mut self.filtered
            && !filtered.finished
        {
            filtered.view = Some(saved.name.clone());
        }
        self.status = match missing {
            0 => format!("Showing the view \"{}\"", saved.name),
            1 => format!(
                "Showing the view \"{}\"; one of its columns isn't in this file",
                saved.name
            ),
            missing => format!(
                "Showing the view \"{}\"; {missing} of its columns aren't in this file",
                saved.name
            ),
        };
    }

    /// The Steps menu's contents.
    pub(in crate::app) fn steps_menu(&mut self, ui: &mut egui::Ui) {
        let mut action = None;
        let shown = self.grid_view();
        ui.horizontal(|ui| {
            ui.add_space(Spacing::Sm.px());
            let undo = if shown.is_none() {
                "Back to the grid's view".to_owned()
            } else {
                self.view_history.undo_label().map_or_else(
                    || "Nothing to undo".to_owned(),
                    |label| format!("Undo {label}"),
                )
            };
            if ui
                .add_enabled_ui(self.can_undo_view(), |ui| {
                    widgets::tool_button(ui, Some(Icon::Undo), "Undo", false)
                })
                .inner
                .on_hover_text(format!("{undo} (Ctrl+Z)"))
                .on_disabled_hover_text("Nothing to undo")
                .clicked()
            {
                action = Some(StepAction::Undo);
            }
            let redo = self.view_history.redo_label().filter(|_| shown.is_some());
            if ui
                .add_enabled_ui(redo.is_some(), |ui| {
                    widgets::tool_button(ui, Some(Icon::Redo), "Redo", false)
                })
                .inner
                .on_hover_text(format!(
                    "Redo {} (Ctrl+Y)",
                    redo.clone().unwrap_or_default()
                ))
                .on_disabled_hover_text("Nothing to redo")
                .clicked()
            {
                action = Some(StepAction::Redo);
            }
        });
        ui.separator();
        widgets::menu_caption(ui, "Applied to this view");
        match &shown {
            None => widgets::menu_caption(
                ui,
                "A SQL result is shown. Undo goes back to the grid's filter, sort and columns.",
            ),
            Some(view) => {
                let list = steps(view);
                if list.is_empty() {
                    widgets::menu_caption(
                        ui,
                        "Nothing yet: filters, sorts and column changes show here.",
                    );
                }
                for step in &list {
                    ui.horizontal(|ui| {
                        // In line with the captions and menu items.
                        ui.add_space(Spacing::Sm.px());
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if widgets::tool_button(ui, Some(Icon::Close), "", false)
                                .on_hover_text("Take this step away")
                                .clicked()
                            {
                                action = Some(StepAction::Remove(step.kind));
                            }
                            ui.with_layout(Layout::top_down_justified(Align::Min), |ui| {
                                ui.add_space(Spacing::Xs.px());
                                ui.add(egui::Label::new(&step.label).truncate())
                                    .on_hover_text(&step.label);
                            });
                        });
                    });
                }
                if list.len() > 1 && widgets::menu_item(ui, "Remove all steps", "").clicked() {
                    action = Some(StepAction::RemoveAll);
                }
            }
        }
        ui.separator();
        widgets::menu_caption(ui, "Saved views");
        ui.horizontal(|ui| {
            ui.add_space(Spacing::Sm.px());
            let name = ui.add(
                egui::TextEdit::singleline(&mut self.saved_view_name)
                    .desired_width(STEPS_MENU_WIDTH - SAVE_BUTTON_ROOM)
                    .hint_text("Name for this view"),
            );
            let enter = name.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter));
            if widgets::tool_button(ui, Some(Icon::Bookmark), "Save", false)
                .on_hover_text(
                    "Save the filter, sort and columns under this name; the same name replaces it",
                )
                .clicked()
                || enter
            {
                action = Some(StepAction::Save);
            }
        });
        if self.session.saved_views.is_empty() {
            widgets::menu_caption(ui, "Saved views apply to any file with the same columns.");
        }
        egui::ScrollArea::vertical()
            .max_height(SAVED_VIEWS_HEIGHT)
            .show(ui, |ui| {
                for (index, saved) in self.session.saved_views.iter().enumerate() {
                    if self.confirm_delete_view.as_deref() == Some(saved.name.as_str()) {
                        ui.horizontal(|ui| {
                            ui.add_space(Spacing::Md.px());
                            ui.add(
                                egui::Label::new(format!("Delete \"{}\"?", saved.name)).truncate(),
                            );
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if ui.button("Keep").clicked() {
                                    action = Some(StepAction::KeepSaved);
                                }
                                if ui.button("Delete").clicked() {
                                    action = Some(StepAction::Delete(index));
                                }
                            });
                        });
                        continue;
                    }
                    let parts = steps(&saved.view);
                    let summary = match parts.len() {
                        1 => "1 step".to_owned(),
                        count => format!("{count} steps"),
                    };
                    let details = parts
                        .iter()
                        .map(|step| step.label.as_str())
                        .collect::<Vec<_>>()
                        .join("\n");
                    ui.horizontal(|ui| {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if widgets::tool_button(ui, Some(Icon::Close), "", false)
                                .on_hover_text("Delete this saved view")
                                .clicked()
                            {
                                action = Some(StepAction::AskDelete(saved.name.clone()));
                            }
                            ui.with_layout(Layout::top_down_justified(Align::Min), |ui| {
                                if widgets::menu_item(ui, &saved.name, &summary)
                                    .on_hover_text(&details)
                                    .clicked()
                                {
                                    action = Some(StepAction::Apply(index));
                                }
                            });
                        });
                    });
                }
            });

        match action {
            Some(StepAction::Undo) => self.undo_view(),
            Some(StepAction::Redo) => self.redo_view(),
            Some(StepAction::Remove(kind)) => {
                if let Some(view) = &shown {
                    self.apply_grid_view(&without(view, kind));
                    self.status = "Took a step away; Ctrl+Z puts it back".to_owned();
                }
            }
            Some(StepAction::RemoveAll) => {
                self.apply_grid_view(&GridView::default());
                self.status = "Took every step away; Ctrl+Z puts them back".to_owned();
            }
            Some(StepAction::Save) => self.save_grid_view(),
            Some(StepAction::Apply(index)) => {
                self.apply_saved_view(index);
                widgets::close_menu(ui);
            }
            Some(StepAction::AskDelete(name)) => self.confirm_delete_view = Some(name),
            Some(StepAction::KeepSaved) => self.confirm_delete_view = None,
            Some(StepAction::Delete(index)) => {
                self.confirm_delete_view = None;
                self.session.remove_saved_view(index);
                self.persist_session();
            }
            None => {}
        }
    }
}
