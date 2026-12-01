//! The Summarize dialog (ADR 0028): rows by up to three columns, values per
//! group, and a column's values spread across, run as SQL in the SQL workspace.

use super::super::*;
use super::{
    charts::{caption, column_picker, field, measure_field},
    spacing::Spacing,
    widgets::{self, Icon},
};
use crate::summarize::{Grouping, MAX_MEASURES, MAX_PIVOT_COLUMNS, MAX_ROW_GROUPS, filter_sql};

/// Width of the Summarize dialog.
const DIALOG_WIDTH: f32 = 460.0;

impl PaviApp {
    /// Opens the dialog, grouping rows by `column` when one is given.
    pub(in crate::app) fn open_summarize(&mut self, column: Option<String>) {
        if let Some(column) = column {
            self.summarize.config.rows = vec![Grouping::new(column)];
        } else if self
            .summarize
            .config
            .rows
            .iter()
            .all(|row| row.column.is_empty())
            && let Some(dataset) = &self.dataset
        {
            // The first text column, else the first column.
            let schema = dataset.source.schema();
            let first = schema
                .fields()
                .iter()
                .find(|field| parquet_reader::types::is_string(field.data_type()))
                .or_else(|| schema.fields().first())
                .map(|field| field.name().clone());
            if let Some(first) = first {
                self.summarize.config.rows = vec![Grouping::new(first)];
            }
        }
        self.summarize.error = None;
        self.summarize.visible = true;
    }

    /// The type of a column of the open file, by name (ignoring case).
    fn column_type(&self, name: &str) -> Option<arrow_schema::DataType> {
        let schema = self.dataset.as_ref()?.source.schema();
        schema
            .fields()
            .iter()
            .find(|field| field.name() == name)
            .or_else(|| {
                schema
                    .fields()
                    .iter()
                    .find(|field| field.name().eq_ignore_ascii_case(name))
            })
            .map(|field| field.data_type().clone())
    }

    /// Starts the summary: with a pivot, first lists its column's values;
    /// then writes the query into the SQL editor and runs it.
    pub(in crate::app) fn run_summarize(&mut self) {
        self.summarize.cancel();
        self.summarize.error = None;
        self.summarize.filter = self.active_filter().and_then(filter_sql);
        let type_of = |name: &str| self.column_type(name);
        let found = self
            .summarize
            .config
            .pivot_values_sql(&type_of, self.summarize.filter.as_deref());
        let sql = match found {
            Ok(Some(sql)) => sql,
            Ok(None) => {
                self.finish_summarize();
                return;
            }
            Err(error) => {
                self.summarize.error = Some(format!("{error:#}"));
                return;
            }
        };
        let started = (|| -> anyhow::Result<pavi_query::QueryExecution> {
            let (tables, _) = self
                .sql_tables()
                .ok_or_else(|| anyhow::anyhow!("open a file first"))?;
            let plan = SqlAst::parse(&sql)?.to_logical_plan_with(&tables)?;
            let runtime = self
                .runtime
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("the background runtime is unavailable"))?;
            QueryEngine::new(runtime).execute(&plan, GenerationId(0))
        })();
        match started {
            Ok(execution) => self.summarize.finding = Some(Box::new(execution)),
            Err(error) => self.summarize.error = Some(format!("{error:#}")),
        }
    }

    /// Takes in the pivot column's values; runs the summary once they are all in.
    pub(in crate::app) fn poll_summarize(&mut self) {
        loop {
            let Some(finding) = &mut self.summarize.finding else {
                return;
            };
            match finding.poll_next_batch() {
                Ok(QueryPoll::Pending) => return,
                Ok(QueryPoll::Batch(batch)) => {
                    let column = batch.batch.column(0);
                    for row in 0..batch.batch.num_rows() {
                        match parquet_reader::value::scalar_text(column.as_ref(), row) {
                            Ok(value) => self.summarize.values.push(value),
                            Err(error) => {
                                self.summarize.cancel();
                                self.summarize.error = Some(format!("{error:#}"));
                                return;
                            }
                        }
                    }
                }
                Ok(QueryPoll::Finished) => {
                    self.summarize.finding = None;
                    self.finish_summarize();
                    return;
                }
                Err(error) => {
                    let error = format!("{error:#}");
                    self.summarize.cancel();
                    self.summarize.error = Some(if error.contains("in-memory group budget") {
                        "the column spread across has too many different values; pick one with \
                         fewer, or group its dates by month or year"
                            .to_owned()
                    } else {
                        error
                    });
                    return;
                }
            }
        }
    }

    /// Writes the summary query into the SQL editor and runs it.
    fn finish_summarize(&mut self) {
        let values = std::mem::take(&mut self.summarize.values);
        let type_of = |name: &str| self.column_type(name);
        match self
            .summarize
            .config
            .sql(&type_of, self.summarize.filter.as_deref(), &values)
        {
            Ok(sql) => {
                self.summarize.visible = false;
                self.sql_input = sql;
                self.sql_completion = None;
                self.workspace = Workspace::Sql;
                self.run_sql();
            }
            Err(error) => self.summarize.error = Some(format!("{error:#}")),
        }
    }

    pub(in crate::app) fn show_summarize_window(&mut self, ctx: &egui::Context) {
        if !self.summarize.visible {
            return;
        }
        let names = self
            .dataset
            .as_ref()
            .map(|dataset| dataset.column_names.clone())
            .unwrap_or_default();
        let types = names
            .iter()
            .map(|name| self.column_type(name))
            .collect::<Vec<_>>();
        let temporal = |name: &str| {
            names
                .iter()
                .position(|other| other.eq_ignore_ascii_case(name.trim()))
                .and_then(|index| types[index].as_ref())
                .is_some_and(parquet_reader::types::is_temporal)
        };
        let filter_note = match self.active_filter() {
            None => "Summarizes every row of the file.",
            Some(filter) if filter_sql(filter).is_some() => {
                "Summarizes the rows that pass the grid's filter."
            }
            Some(_) => {
                "The grid's filter has no SQL form (* contains), so every row of the file is \
                 summarized."
            }
        };
        if self.summarize.finding.is_some() {
            ctx.request_repaint_after(widgets::BUSY_REPAINT);
        }
        let mut open = true;
        let mut run = false;
        let state = &mut self.summarize;
        egui::Window::new("Summarize")
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .default_width(DIALOG_WIDTH)
            .show(ctx, |ui| {
                ui.set_width(DIALOG_WIDTH);
                ui.spacing_mut().item_spacing = Spacing::Md.vec(Spacing::Sm);
                caption(ui, filter_note);
                let config = &mut state.config;
                widgets::card(ui, |ui| {
                    let count = config.rows.len();
                    let mut remove = None;
                    for (index, row) in config.rows.iter_mut().enumerate() {
                        let label = if index == 0 { "Rows by" } else { "then by" };
                        ui.horizontal(|ui| {
                            field(ui, label, |ui| {
                                column_picker(
                                    ui,
                                    &format!("summarize_row_{index}"),
                                    &mut row.column,
                                    &names,
                                );
                            });
                            if temporal(&row.column) {
                                dates_menu(ui, &format!("summarize_row_dates_{index}"), row);
                            }
                            if count > 1
                                && widgets::tool_button(ui, Some(Icon::Close), "", false)
                                    .on_hover_text("Stop grouping by this column")
                                    .clicked()
                            {
                                remove = Some(index);
                            }
                        });
                    }
                    if let Some(index) = remove {
                        config.rows.remove(index);
                    }
                    if config.rows.len() < MAX_ROW_GROUPS {
                        field(ui, "", |ui| {
                            if widgets::tool_button(
                                ui,
                                Some(Icon::Plus),
                                "Group by another column",
                                false,
                            )
                            .clicked()
                            {
                                config.rows.push(Grouping::new(String::new()));
                            }
                        });
                    }
                });
                widgets::card(ui, |ui| {
                    let mut spread = config.columns.is_some();
                    if widgets::switch(ui, &mut spread, "Spread a column's values across").changed()
                    {
                        config.columns = spread.then(|| Grouping::new(String::new()));
                    }
                    if let Some(columns) = &mut config.columns {
                        ui.horizontal(|ui| {
                            field(ui, "Columns", |ui| {
                                column_picker(ui, "summarize_columns", &mut columns.column, &names);
                            });
                            if temporal(&columns.column) {
                                dates_menu(ui, "summarize_columns_dates", columns);
                            }
                        });
                        caption(
                            ui,
                            &format!(
                                "The {MAX_PIVOT_COLUMNS} values with the most rows become columns; \
                                 the rest add up to Other."
                            ),
                        );
                        widgets::switch(ui, &mut config.total, "Add a Total column");
                    }
                });
                widgets::card(ui, |ui| {
                    let pivot = config.columns.is_some();
                    let shown = if pivot { 1 } else { config.measures.len() };
                    let mut remove = None;
                    for index in 0..shown {
                        let label = if index == 0 { "Show" } else { "and" };
                        if measure_field(
                            ui,
                            label,
                            index,
                            &mut config.measures[index],
                            &names,
                            shown > 1,
                        ) {
                            remove = Some(index);
                        }
                    }
                    if let Some(index) = remove {
                        config.measures.remove(index);
                    }
                    if pivot {
                        caption(ui, "A table with columns spread across shows one value.");
                    } else if config.measures.len() < MAX_MEASURES {
                        field(ui, "", |ui| {
                            if widgets::tool_button(ui, Some(Icon::Plus), "Add a value", false)
                                .clicked()
                            {
                                config.measures.push((Measure::Sum, String::new()));
                            }
                        });
                    }
                });
                if let Some(error) = &state.error {
                    widgets::error(ui, error);
                }
                ui.horizontal(|ui| {
                    if widgets::primary_button(ui, Some(Icon::Table), "Summarize").clicked() {
                        run = true;
                    }
                    if state.finding.is_some() {
                        widgets::spinner(ui, Some(12.0));
                        caption(ui, "Finding the columns…");
                    } else {
                        caption(ui, "Runs as a SQL query you can change in the SQL editor.");
                    }
                });
            });
        if !open {
            self.summarize.cancel();
            self.summarize.visible = false;
        } else if run {
            self.run_summarize();
        }
    }
}

/// A menu choosing how a date column is grouped.
fn dates_menu(ui: &mut egui::Ui, id_salt: &str, grouping: &mut Grouping) {
    widgets::menu(
        ui,
        id_salt,
        None,
        &format!("by {}", grouping.dates.label().to_lowercase()),
        false,
        140.0,
        |ui| {
            for bucket in DateBucket::ALL {
                if widgets::menu_item(ui, bucket.label(), "").clicked() {
                    grouping.dates = bucket;
                    widgets::close_menu(ui);
                }
            }
        },
    )
    .on_hover_text("How dates are grouped");
}
