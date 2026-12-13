//! The Add column dialog (ADR 0030): a name and a formula, checked as it is
//! typed, with the file's columns and the functions a click away. It runs as
//! SQL in the SQL workspace.

use super::super::*;
use super::{
    charts::{caption, field},
    spacing::Spacing,
    theme,
    widgets::{self, Icon},
};
use crate::formula::{FUNCTIONS, MAX_FORMULA_CHARS, MAX_NAME_CHARS};
use crate::summarize::filter_sql;

/// Rows the formula box shows.
const FORMULA_ROWS: usize = 3;
/// Width of the Columns and Functions menus.
const INSERT_MENU_WIDTH: f32 = 300.0;
/// Height the Columns and Functions menus scroll within.
const INSERT_MENU_HEIGHT: f32 = 320.0;

fn formula_editor_id() -> egui::Id {
    egui::Id::unique("formula_editor")
}

impl PaviApp {
    /// Opens the dialog; with a source column, a new formula starts from it.
    pub(in crate::app) fn open_formula(&mut self, source: Option<usize>) {
        self.refresh_formula_stack();
        let column = source.and_then(|source| {
            self.dataset
                .as_ref()
                .and_then(|dataset| dataset.column_names.get(source).cloned())
        });
        if let Some(column) = column
            && self.formula.formula.trim().is_empty()
        {
            self.formula.formula = crate::sql_editor::quote_column(&column);
        }
        if self.formula.name.trim().is_empty() {
            self.formula.name = "Calculation".to_owned();
        }
        self.formula.error = None;
        self.formula.visible = true;
    }

    /// Keeps the columns added before only while the grid shows the query
    /// that added them, as the SQL editor still holds it: after anything
    /// else, a new formula starts from the file again.
    pub(in crate::app) fn refresh_formula_stack(&mut self) {
        let showing_sql = self
            .filtered
            .as_ref()
            .is_some_and(|filtered| filtered.kind == QueryKind::Sql);
        let live = self.formula.stack.as_ref().is_some_and(|stack| {
            showing_sql && self.sql_error.is_none() && stack.written.trim() == self.sql_input.trim()
        });
        if !live {
            self.formula.stack = None;
        }
    }

    /// Takes away the added columns from `from` on: a chip's ×. Without any
    /// left, the grid shows its own view again; else the query is written
    /// again for those kept, in the filter and order they were added in.
    pub(in crate::app) fn drop_added_columns(&mut self, from: usize) {
        let Some(stack) = self.formula.stack.take() else {
            return;
        };
        let mut keep = stack.columns.get(..from).unwrap_or_default().to_vec();
        let Some(last) = keep.pop() else {
            self.workspace = Workspace::Grid;
            match &stack.view {
                Some(view) => {
                    self.apply_grid_view(view);
                    self.status = "Took the added columns away".to_owned();
                }
                None => self.undo_view(),
            }
            return;
        };
        let Some(dataset) = &self.dataset else {
            return;
        };
        match crate::formula::sql_showing(
            &last.name,
            &last.formula,
            &dataset.column_names,
            &keep,
            stack.filter.as_deref(),
            &stack.order,
            &stack.shown,
        ) {
            Ok(sql) => {
                keep.push(last);
                self.formula.stack = Some(crate::formula::Stack {
                    columns: keep,
                    filter: stack.filter,
                    order: stack.order,
                    shown: stack.shown,
                    view: stack.view,
                    written: sql.clone(),
                });
                self.sql_input = sql;
                self.sql_completion = None;
                self.run_sql();
                self.status = "Took an added column away".to_owned();
            }
            Err(error) => {
                self.formula.stack = Some(stack);
                self.status = format!("Could not take the column away: {error:#}");
            }
        }
    }

    /// Writes the formula as SQL into the editor and runs it: on the columns
    /// added before, if the grid still shows them, else through the grid's
    /// filter and in the grid's order.
    pub(in crate::app) fn run_formula(&mut self) {
        self.refresh_formula_stack();
        let Some(dataset) = &self.dataset else {
            return;
        };
        let columns = dataset.column_names.clone();
        let schema = dataset.source.schema();
        let data_type = match self.formula.check(&schema) {
            Ok(data_type) => data_type,
            Err(problem) => {
                self.formula.error = Some(problem);
                return;
            }
        };
        let (filter, order, shown) = match &self.formula.stack {
            Some(stack) => (
                stack.filter.clone(),
                stack.order.clone(),
                stack.shown.clone(),
            ),
            None => (
                self.active_filter().and_then(filter_sql),
                self.sort_order(),
                // The grid's visible columns, in its order: hidden ones stay hidden.
                self.column_layout
                    .visible()
                    .iter()
                    .filter_map(|&source| columns.get(source).cloned())
                    .collect(),
            ),
        };
        match crate::formula::sql_showing(
            &self.formula.name,
            &self.formula.formula,
            &columns,
            self.formula.added(),
            filter.as_deref(),
            &order,
            &shown,
        ) {
            Ok(sql) => {
                let first = self.formula.stack.is_none();
                let view = if first { self.grid_view() } else { None };
                self.formula
                    .record(data_type, filter, order, shown, sql.clone());
                if first && let Some(stack) = &mut self.formula.stack {
                    stack.view = view;
                }
                self.formula.visible = false;
                self.formula.error = None;
                self.formula.name.clear();
                self.formula.formula.clear();
                self.sql_input = sql;
                self.sql_completion = None;
                self.workspace = Workspace::Sql;
                self.run_sql();
            }
            Err(error) => self.formula.error = Some(format!("{error:#}")),
        }
    }

    pub(in crate::app) fn show_formula_window(&mut self, ctx: &egui::Context) {
        if !self.formula.visible {
            return;
        }
        let Some(dataset) = &self.dataset else {
            self.formula.visible = false;
            return;
        };
        let schema = dataset.source.schema();
        let mut names = dataset.column_names.clone();
        let added = self
            .formula
            .added()
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        names.extend(added.iter().cloned());
        let filter_note = if added.is_empty() {
            match self.active_filter() {
                None => "Shows every row of the file with the new column.".to_owned(),
                Some(filter) if filter_sql(filter).is_some() => {
                    "Shows the rows that pass the grid's filter, with the new column.".to_owned()
                }
                Some(_) => "The grid's filter has no SQL form (* contains), so every row of the \
                            file is shown."
                    .to_owned(),
            }
        } else {
            format!(
                "Adds to the result shown, so the formula can use {}.",
                added.join(", ")
            )
        };
        let mut start_over = false;
        let mut open = true;
        let mut run = false;
        let mut insert = None;
        let state = &mut self.formula;
        widgets::dialog(ctx, "Add a column", &mut open)
            .default_width(theme::DIALOG_WIDTH)
            .show(ctx, |ui| {
                ui.set_width(theme::DIALOG_WIDTH);
                ui.spacing_mut().item_spacing = Spacing::Md.vec(Spacing::Sm);
                ui.horizontal(|ui| {
                    caption(ui, &filter_note);
                    if !added.is_empty()
                        && widgets::tool_button(ui, None, "Start from the file", false)
                            .on_hover_text(
                                "Leave out the columns added before; the grid's filter and sort \
                                 apply again",
                            )
                            .clicked()
                    {
                        start_over = true;
                    }
                });
                widgets::card(ui, |ui| {
                    field(ui, "Name", |ui| {
                        ui.add(
                            egui::TextEdit::singleline(&mut state.name)
                                .char_limit(MAX_NAME_CHARS)
                                .desired_width(f32::INFINITY)
                                .hint_text("Name of the new column"),
                        );
                    });
                    caption(ui, "Formula");
                    let editor = ui.add(
                        egui::TextEdit::multiline(&mut state.formula)
                            .id(formula_editor_id())
                            .code_editor()
                            .char_limit(MAX_FORMULA_CHARS)
                            .desired_rows(FORMULA_ROWS)
                            .desired_width(f32::INFINITY)
                            .hint_text("price * qty"),
                    );
                    // Ctrl+Enter adds the column, as it runs a query in the editor.
                    if editor.has_focus()
                        && ui.input(|input| {
                            input.key_pressed(egui::Key::Enter) && input.modifiers.command
                        })
                    {
                        run = true;
                    }
                    ui.horizontal(|ui| {
                        insert = insert.take().or(columns_menu(ui, &names));
                        insert = insert.take().or(functions_menu(ui));
                    });
                    let empty = state.formula.trim().is_empty();
                    match state.check(&schema) {
                        // Nothing written yet is not a mistake.
                        _ if empty => caption(ui, "Write a formula, such as price * qty."),
                        Ok(data_type) => {
                            let words = crate::formula::type_words(&data_type);
                            ui.label(
                                egui::RichText::new(format!("Gives {words}"))
                                    .font(theme::small())
                                    .color(theme::success()),
                            );
                        }
                        Err(problem) => {
                            widgets::error(ui, &problem);
                        }
                    }
                });
                caption(
                    ui,
                    "Column names as they are, or in \"double quotes\" with spaces or capitals; \
                     text in 'single quotes'.",
                );
                if let Some(error) = &state.error {
                    widgets::error(ui, error);
                }
                ui.horizontal(|ui| {
                    let ready = state.check(&schema).is_ok();
                    if ui
                        .add_enabled_ui(ready, |ui| {
                            widgets::primary_button(ui, Some(Icon::Plus), "Add column")
                        })
                        .inner
                        .clicked()
                    {
                        run = true;
                    }
                    caption(ui, "Runs as a SQL query you can change in the SQL editor.");
                });
            });
        if let Some(text) = insert {
            self.insert_into_formula(ctx, &text);
        }
        if start_over {
            self.formula.stack = None;
        }
        if !open {
            self.formula.visible = false;
        } else if run {
            self.run_formula();
        }
    }

    /// Puts `text` into the formula where the cursor was, and the cursor after it.
    fn insert_into_formula(&mut self, ctx: &egui::Context, text: &str) {
        let id = formula_editor_id();
        let mut state = egui::TextEdit::load_state(ctx, id).unwrap_or_default();
        let length = self.formula.formula.chars().count();
        let (start, end) = state
            .cursor
            .char_range()
            .map(|range| {
                let (a, b) = (range.primary.index.0, range.secondary.index.0);
                (a.min(b).min(length), a.max(b).min(length))
            })
            .unwrap_or((length, length));
        let (updated, cursor) =
            crate::sql_editor::complete(&self.formula.formula, start, end, text);
        self.formula.formula = updated;
        state
            .cursor
            .set_char_range(Some(egui::text::CCursorRange::one(
                egui::text::CCursor::new(cursor),
            )));
        state.store(ctx, id);
        ctx.memory_mut(|memory| memory.request_focus(id));
    }
}

/// A menu of the file's columns; the one clicked, ready for a formula.
fn columns_menu(ui: &mut egui::Ui, names: &[String]) -> Option<String> {
    let mut chosen = None;
    widgets::menu(
        ui,
        "formula_columns",
        Some(Icon::Columns),
        "Columns",
        false,
        INSERT_MENU_WIDTH,
        |ui| {
            egui::ScrollArea::vertical()
                .max_height(INSERT_MENU_HEIGHT)
                .show(ui, |ui| {
                    for name in names {
                        if widgets::menu_item(ui, name, "").clicked() {
                            chosen = Some(crate::sql_editor::quote_column(name));
                            widgets::close_menu(ui);
                        }
                    }
                });
        },
    )
    .on_hover_text("Put a column's name into the formula");
    chosen
}

/// A menu of functions by group; the one clicked, as an example to fill in.
fn functions_menu(ui: &mut egui::Ui) -> Option<String> {
    let mut chosen = None;
    widgets::menu(
        ui,
        "formula_functions",
        None,
        "Functions",
        false,
        INSERT_MENU_WIDTH,
        |ui| {
            egui::ScrollArea::vertical()
                .max_height(INSERT_MENU_HEIGHT)
                .show(ui, |ui| {
                    for (index, (group, functions)) in FUNCTIONS.iter().enumerate() {
                        if index > 0 {
                            ui.separator();
                        }
                        widgets::menu_caption(ui, group);
                        for (insert, help) in *functions {
                            if widgets::menu_item(ui, insert, "")
                                .on_hover_text(*help)
                                .clicked()
                            {
                                chosen = Some((*insert).to_owned());
                                widgets::close_menu(ui);
                            }
                        }
                    }
                });
        },
    )
    .on_hover_text("Put a function into the formula; replace its example names with columns");
    chosen
}
