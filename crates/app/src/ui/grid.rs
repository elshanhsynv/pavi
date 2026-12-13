use super::super::*;
use super::{
    inspector::type_label,
    spacing::Spacing,
    theme,
    widgets::{self, Icon},
};

/// Recent files offered on the start screen.
const RECENT_ON_START: usize = 4;
/// Height of the pinned header row.
const HEADER_HEIGHT: f32 = 28.0;
/// Pinned columns stop once they would cover more than this share of the grid.
const MAX_PINNED_SHARE: f32 = 0.6;
/// Width of the find box.
const FIND_BOX_WIDTH: f32 = 240.0;
/// Width of the menu a right-click on a cell opens.
const CELL_MENU_WIDTH: f32 = 220.0;
/// Width of the menu a right-click on a header opens.
const HEADER_MENU_WIDTH: f32 = 220.0;

struct Header {
    source: Option<usize>,
    name: String,
    data_type: String,
    /// Color of the type label.
    color: egui::Color32,
    /// Values are right-aligned.
    numeric: bool,
    /// Its values can be filtered by (`types::is_comparable`).
    filterable: bool,
    /// Numbers that add up (`types::is_summable`), for the analyses.
    summable: bool,
}

impl Header {
    fn new(source: Option<usize>, name: &str, data_type: Option<&arrow_schema::DataType>) -> Self {
        Self {
            source,
            name: name.to_owned(),
            data_type: data_type.map(type_label).unwrap_or_default(),
            color: data_type.map_or(theme::muted(), type_color),
            numeric: data_type.is_some_and(arrow_schema::DataType::is_numeric),
            filterable: data_type.is_some_and(parquet_reader::types::is_comparable),
            summable: data_type.is_some_and(parquet_reader::types::is_summable),
        }
    }
}

impl PaviApp {
    pub(in crate::app) fn show_grid(&mut self, ui: &mut egui::Ui) {
        if self.find.open && self.dataset.is_some() {
            self.show_find_bar(ui);
        }
        self.show_view_chips(ui);
        egui::Frame::new().fill(theme::background()).show(ui, |ui| {
            ui.set_min_size(ui.available_size());
            ui.spacing_mut().item_spacing = Spacing::None.vec(Spacing::None);
            ui.spacing_mut().interact_size.y = ROW_HEIGHT;
            // No springing past the ends: the grid moves its row window under
            // the scroll offset, and a spring-back's speed would carry over
            // into the moved window. A jump past the end stops at the end.
            ui.spacing_mut().scroll.kinetic.rubber_band = false;
            self.show_grid_content(ui);
        });
    }

    fn show_grid_content(&mut self, ui: &mut egui::Ui) {
        if self.filtered.is_some() {
            self.show_filtered_grid(ui);
            return;
        }
        if self.dataset.is_none() {
            self.show_closed_state(ui);
            return;
        }
        if self.grid.rows == 0 {
            widgets::placeholder(ui, |ui| {
                ui.heading("This file has no rows");
                ui.label(
                    RichText::new("Its schema and metadata are in the Inspector (Ctrl+I).")
                        .color(theme::muted()),
                );
            });
            return;
        }

        self.handle_grid_keyboard(ui.ctx(), 0);

        let names = self
            .dataset
            .as_ref()
            .map(|dataset| dataset.column_names.clone())
            .unwrap_or_default();
        let visible = self
            .column_layout
            .visible()
            .iter()
            .filter_map(|source| {
                names.get(*source).map(|name| {
                    (
                        *source,
                        name.clone(),
                        self.column_layout.width(*source, INITIAL_COLUMN_WIDTH),
                    )
                })
            })
            .collect::<Vec<_>>();
        let headers = visible
            .iter()
            .map(|(source, name, _)| {
                let schema = self.dataset.as_ref().map(|d| d.source.schema());
                Header::new(
                    Some(*source),
                    name,
                    schema
                        .as_ref()
                        .map(|schema| schema.field(*source).data_type()),
                )
            })
            .collect::<Vec<_>>();
        let columns = visible.len();
        if columns == 0 {
            widgets::placeholder(ui, |ui| {
                ui.heading("Every column is hidden");
                ui.label(
                    RichText::new("Show one from Columns in the top bar.").color(theme::muted()),
                );
            });
            return;
        }
        let windowed = self.grid.is_windowed();
        let header_rows = usize::from(!self.freeze_header);
        let gutter = row_number_width(self.grid.rows);
        let selected_row = self.grid.selection.map(|(row, _)| row);
        let area = ui.available_rect_before_wrap();
        self.note_page_rows(area.height());
        let mut jump_row = None;
        let mut reveal_row = None;
        if let Some(row) = self.reveal_row.take() {
            if windowed {
                // Scroll by as little as brings the whole row into view.
                if let Some((first, last)) = self.visible_rows {
                    if row < first {
                        self.scroll_grid_to(row, header_rows);
                    } else if row > last {
                        self.scroll_grid_to(row.saturating_sub(last - first), header_rows);
                    }
                }
            } else {
                reveal_row = Some(ui_row_count(row));
            }
        }
        if let Some(row) = self.jump_target.take() {
            if windowed {
                // Move the window around the target and set the scroll offset
                // directly, which applies this frame (`scroll_to_row` lands a frame
                // or two later, after re-centering would already have run).
                let rows_in_view = crate::cast::count(f64::from(
                    ((area.height() - HEADER_HEIGHT) / ROW_HEIGHT).max(1.0),
                ));
                let top = row.saturating_sub(rows_in_view / 2);
                self.scroll_grid_to(top, header_rows);
            } else {
                jump_row = Some(ui_row_count(row));
            }
        }
        let base = self.grid.window_base;
        let scroll_offset = self.grid_scroll_offset.take();
        self.pages.clear_visible();
        self.drawn_rows = None;
        self.visible_rows = None;
        // Large files: the table holds one window of rows and PAVI draws a scrollbar
        // for the whole file in a strip on the right.
        let scrollbar = windowed.then(|| {
            egui::Rect::from_min_max(
                egui::pos2(area.right() - SCROLLBAR_WIDTH, area.top()),
                area.max,
            )
        });
        let table_area = if windowed {
            area.with_max_x(area.right() - SCROLLBAR_WIDTH - 2.0)
        } else {
            area
        };
        let pinned = self.pinned_columns();
        let scroll_x = self.grid_scroll_x.take();
        let mut frame = PinnedFrame::default();
        let widths = visible
            .iter()
            .map(|(_, _, width)| *width)
            .collect::<Vec<_>>();
        let (table_id, stale_table) = self.column_table_id(FILE_TABLE, &widths);
        // The table's vertical scroll offset after this frame (egui applies wheel
        // movement at the end of the frame, after the rows were drawn).
        let (body, offset_x, viewport) = ui
            .scope_builder(egui::UiBuilder::new().max_rect(table_area), |ui| {
                let mut sideways = egui::ScrollArea::horizontal().id_salt("grid_horizontal");
                if let Some(x) = scroll_x {
                    sideways = sideways.horizontal_scroll_offset(x);
                }
                let output = sideways.show(ui, |ui| {
                    ui.set_min_width(
                        (widths.iter().sum::<f32>() + gutter).max(ui.available_width()),
                    );
                    if let Some(stale) = stale_table {
                        TableBuilder::new(ui).id_salt(stale).reset();
                    }
                    let mut table = TableBuilder::new(ui)
                        .id_salt(table_id)
                        .striped(true)
                        // Rows are exactly ROW_HEIGHT and columns their own
                        // widths: the row and scrollbar arithmetic counts on it.
                        .cell_margin(egui::Margin::ZERO)
                        .resizable(true)
                        .cell_layout(Layout::left_to_right(Align::Center))
                        .column(Column::exact(gutter));
                    for width in &widths {
                        table = table.column(data_column(*width));
                    }
                    // An empty last column takes the leftover width, so data
                    // columns keep their own widths.
                    table = table.column(Column::remainder());
                    if windowed {
                        table = table.scroll_bar_visibility(
                            egui::scroll_area::ScrollBarVisibility::AlwaysHidden,
                        );
                    }
                    if let Some(offset) = scroll_offset {
                        table = table.vertical_scroll_offset(offset);
                    }
                    if let Some(row) = jump_row {
                        table = table
                            .scroll_to_row(row.saturating_add(header_rows), Some(Align::Center));
                    } else if let Some(row) = reveal_row {
                        table = table.scroll_to_row(row.saturating_add(header_rows), None);
                    }
                    table
                        .header(
                            if self.freeze_header {
                                HEADER_HEIGHT
                            } else {
                                0.0
                            },
                            |header| {
                                if self.freeze_header {
                                    frame.header = Some(self.render_headers(header, &headers));
                                }
                            },
                        )
                        .body(|body| {
                            body.rows(
                                ROW_HEIGHT,
                                ui_row_count(self.grid.window_rows()).saturating_add(header_rows),
                                |mut table_row| {
                                    let index = table_row.index();
                                    if index < header_rows {
                                        frame.header =
                                            Some(self.render_headers(table_row, &headers));
                                        frame.header_in_body = true;
                                        return;
                                    }
                                    let row_index = base + (index - header_rows) as u64;
                                    self.note_drawn_row(row_index);
                                    let current_row = selected_row == Some(row_index);
                                    for page in self.grid.visible_pages(row_index, row_index) {
                                        self.pages.note_visible(page);
                                        self.request_page(page);
                                    }
                                    let row_selected = self.grid.is_row_selected(row_index);
                                    let mut number_click = None;
                                    let (gutter_rect, _) = table_row.col(|ui| {
                                        number_click = row_click(
                                            row_number(ui, row_index, current_row, row_selected),
                                            ui,
                                        );
                                    });
                                    if let Some(extend) = number_click {
                                        self.grid.select_row(row_index, extend);
                                    }
                                    let mut cells = Vec::new();
                                    let mut widths = Vec::with_capacity(columns);
                                    for (column, header) in headers.iter().enumerate() {
                                        let look = CellLook {
                                            selected: self.grid.is_selected(row_index, column),
                                            edges: self.selection_edges(row_index, column),
                                            current_row,
                                            numeric: header.numeric,
                                        };
                                        let text = self
                                            .cell_text(row_index, column)
                                            .unwrap_or_else(|| "…".to_string());
                                        let text = self.formatted(header, text);
                                        let (rect, _) = table_row.col(|ui| {
                                            self.data_cell(ui, row_index, column, &text, look);
                                        });
                                        widths.push(rect.width());
                                        if column < pinned {
                                            cells.push(PinnedCell { rect, text, look });
                                        }
                                    }
                                    table_row.col(|_| {});
                                    frame.rows.push(PinnedRow {
                                        row: row_index,
                                        stripe: index % 2 == 0,
                                        current: current_row,
                                        selected: row_selected,
                                        gutter: gutter_rect,
                                        cells,
                                        widths,
                                    });
                                },
                            );
                        })
                });
                (
                    output.inner,
                    output.state.clamped_offset().x,
                    output.inner_rect,
                )
            })
            .inner;
        let table_offset = body.state.clamped_offset().y;
        self.visible_rows = fully_visible(
            table_offset,
            body.inner_rect.height(),
            header_rows,
            ui_row_count(self.grid.window_rows()),
        )
        .map(|(first, last)| (base + first as u64, base + last as u64))
        .or(self.drawn_rows);
        self.grid_view_x = (offset_x, viewport.width() - gutter);
        self.keep_dragged_widths(ui.ctx(), &headers, frame.drawn_widths());
        self.draw_pinned(ui, frame, &headers, table_area, body.inner_rect);
        if let (Some(bar), Some((first, last)), Some((drawn_first, drawn_last))) =
            (scrollbar, self.visible_rows, self.drawn_rows)
        {
            if let Some(top) = row_scrollbar(ui, bar, self.grid.rows, first, last) {
                self.scroll_grid_to(top, header_rows);
                ui.ctx().request_repaint();
            } else if let Some(new_base) = self.grid.recentered_base(drawn_first, drawn_last) {
                // Keep the exact view: shift the offset by however far the window moved.
                let shift = (new_base as f64 - base as f64) * f64::from(ROW_HEIGHT);
                self.grid.window_base = new_base;
                self.grid_scroll_offset =
                    Some(crate::cast::narrow(f64::from(table_offset) - shift));
                ui.ctx().request_repaint();
            }
        }
        self.pages.cancel_offscreen(&mut self.grid);
        self.apply_header_action(ui.ctx());
        self.apply_cell_action(ui.ctx());
    }

    pub(in crate::app) fn show_filtered_grid(&mut self, ui: &mut egui::Ui) {
        let Some(dataset) = &self.dataset else {
            return;
        };
        let Some(filtered) = self.filtered.as_ref() else {
            return;
        };
        let first_result = filtered.first_result;
        let rows = filtered.rows;
        let received = filtered.received_rows();
        let total = filtered.total();
        let counted_rows = filtered
            .count
            .as_ref()
            .and_then(crate::results::MatchCount::scanned_rows);
        let pending_jump = filtered.pending_jump;
        let file_rows = dataset.source.row_count();
        let finished = filtered.finished;
        let error = filtered.error.clone();
        let kind = filtered.kind;
        let aggregate = filtered.aggregate;
        let scanned = self.scan_fraction();
        // Joins and subqueries are prepared before the query runs (ADR 0009).
        let preparing = filtered
            .execution
            .as_ref()
            .is_some_and(|execution| execution.preparing_progress().is_some());
        let display_columns = filtered.display_columns.clone();
        if rows == 0 {
            widgets::placeholder(ui, |ui| {
                if let Some(error) = error {
                    widgets::error(ui, &error);
                } else if finished {
                    ui.heading(kind.empty_message());
                } else {
                    widgets::spinner(ui, None);
                    ui.label(
                        RichText::new(match scanned {
                            _ if pending_jump.is_some() => format!(
                                "Going to row {}…{}",
                                theme::number(pending_jump.unwrap_or_default() + 1),
                                scanned
                                    .map(|fraction| format!(
                                        " {} of the file scanned",
                                        super::status::percent(fraction)
                                    ))
                                    .unwrap_or_default()
                            ),
                            Some(fraction) if preparing => format!(
                                "{} query running… preparing rows, {} done",
                                kind.label(),
                                super::status::percent(fraction)
                            ),
                            Some(fraction) => format!(
                                "{} query running… {} of the file scanned",
                                kind.label(),
                                super::status::percent(fraction)
                            ),
                            None => format!("{} query running…", kind.label()),
                        })
                        .color(theme::muted()),
                    );
                }
            });
            return;
        }

        let names = if aggregate {
            filtered
                .batches
                .front()
                .map(|batch| {
                    batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|field| field.name().to_owned())
                        .collect()
                })
                .unwrap_or_default()
        } else {
            display_columns
                .iter()
                .filter_map(|(source, _)| dataset.column_names.get(*source).cloned())
                .collect::<Vec<_>>()
        };
        self.handle_grid_keyboard(ui.ctx(), first_result);
        let batch_schema = self
            .filtered
            .as_ref()
            .and_then(|filtered| filtered.batches.front())
            .map(|batch| batch.schema());
        let headers = names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                Header::new(
                    (!aggregate).then_some(display_columns[index].0),
                    name,
                    batch_schema
                        .as_ref()
                        .map(|schema| schema.field(display_columns[index].1).data_type()),
                )
            })
            .collect::<Vec<_>>();
        let columns = names.len();
        let jump_target = self
            .jump_target
            .take()
            .and_then(|row| row.checked_sub(first_result))
            .map(ui_row_count);
        egui::Frame::new()
            .fill(theme::panel())
            .inner_margin(Spacing::Md.symmetric(Spacing::Sm))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                if let Some(error) = error {
                    widgets::error(ui, &error);
                }
                let size = match (total, counted_rows) {
                    (Some(total), _) => format!("of {}", theme::number(total)),
                    (None, Some(counted)) => format!(
                        "of at least {} · counting, {} of the file read",
                        theme::number(received),
                        super::status::percent(counted as f32 / file_rows.max(1) as f32)
                    ),
                    (None, None) => format!("of at least {}", theme::number(received)),
                };
                ui.label(
                    RichText::new(format!(
                        "{} result · rows {}–{} {size}",
                        kind.label(),
                        theme::number(first_result + 1),
                        theme::number(first_result + rows),
                    ))
                    .font(theme::small())
                    .color(theme::muted()),
                );
            });
        let header_rows = usize::from(!self.freeze_header);
        let gutter = row_number_width(first_result.saturating_add(rows));
        let selected_row = self.grid.selection.map(|(row, _)| row);
        let pinned = self.pinned_columns();
        let scroll_x = self.grid_scroll_x.take();
        let mut frame = PinnedFrame::default();
        let area = ui.available_rect_before_wrap();
        self.note_page_rows(area.height());
        // A result larger than the rows held gets PAVI's scrollbar for all of
        // it, which jumps (ADR 0012).
        let bar_total = total.unwrap_or(received);
        let scrollbar = (first_result > 0 || bar_total > first_result + rows).then(|| {
            egui::Rect::from_min_max(
                egui::pos2(area.right() - SCROLLBAR_WIDTH, area.top()),
                area.max,
            )
        });
        let table_area = if scrollbar.is_some() {
            area.with_max_x(area.right() - SCROLLBAR_WIDTH - 2.0)
        } else {
            area
        };
        let reveal = self
            .reveal_row
            .take()
            .and_then(|row| row.checked_sub(first_result))
            .map(ui_row_count);
        let mut drawn: Option<(u64, u64)> = None;
        let widths = self.display_column_widths();
        let (table_id, stale_table) = self.column_table_id(RESULT_TABLE, &widths);
        let mut sideways = egui::ScrollArea::horizontal().id_salt("filtered_grid_horizontal");
        if let Some(x) = scroll_x {
            sideways = sideways.horizontal_scroll_offset(x);
        }
        let output = ui
            .scope_builder(egui::UiBuilder::new().max_rect(table_area), |ui| {
                sideways.show(ui, |ui| {
                    ui.set_min_width(
                        (widths.iter().sum::<f32>() + gutter).max(ui.available_width()),
                    );
                    if let Some(stale) = stale_table {
                        TableBuilder::new(ui).id_salt(stale).reset();
                    }
                    let mut table = TableBuilder::new(ui)
                        .id_salt(table_id)
                        .striped(true)
                        // Rows are exactly ROW_HEIGHT and columns their own
                        // widths: the row and scrollbar arithmetic counts on it.
                        .cell_margin(egui::Margin::ZERO)
                        .resizable(true)
                        .cell_layout(Layout::left_to_right(Align::Center))
                        .column(Column::exact(gutter));
                    for width in &widths {
                        table = table.column(data_column(*width));
                    }
                    table = table.column(Column::remainder());
                    if let Some(row) = jump_target {
                        table = table
                            .scroll_to_row(row.saturating_add(header_rows), Some(Align::Center));
                    } else if let Some(row) = reveal {
                        table = table.scroll_to_row(row.saturating_add(header_rows), None);
                    }
                    table
                        .header(
                            if self.freeze_header {
                                HEADER_HEIGHT
                            } else {
                                0.0
                            },
                            |header| {
                                if self.freeze_header {
                                    frame.header = Some(self.render_headers(header, &headers));
                                }
                            },
                        )
                        .body(|body| {
                            body.rows(
                                ROW_HEIGHT,
                                ui_row_count(rows).saturating_add(header_rows),
                                |mut table_row| {
                                    let index = table_row.index();
                                    if index < header_rows {
                                        frame.header =
                                            Some(self.render_headers(table_row, &headers));
                                        frame.header_in_body = true;
                                        return;
                                    }
                                    let row_index = (index - header_rows) as u64;
                                    if row_index.saturating_add(1) == rows {
                                        self.request_more_filtered();
                                    }
                                    let result_row = first_result.saturating_add(row_index);
                                    drawn = Some(drawn.map_or(
                                        (result_row, result_row),
                                        |(first, last)| {
                                            (first.min(result_row), last.max(result_row))
                                        },
                                    ));
                                    let current_row = selected_row == Some(result_row);
                                    let row_selected = self.grid.is_row_selected(result_row);
                                    let mut number_click = None;
                                    let (gutter_rect, _) = table_row.col(|ui| {
                                        number_click = row_click(
                                            row_number(ui, result_row, current_row, row_selected),
                                            ui,
                                        );
                                    });
                                    if let Some(extend) = number_click {
                                        self.grid.select_row(result_row, extend);
                                    }
                                    let mut cells = Vec::new();
                                    let mut widths = Vec::with_capacity(columns);
                                    for (column, (_, batch_column)) in
                                        display_columns.iter().enumerate()
                                    {
                                        let look = CellLook {
                                            selected: self.grid.is_selected(result_row, column),
                                            edges: self.selection_edges(result_row, column),
                                            current_row,
                                            numeric: headers[column].numeric,
                                        };
                                        let text = self
                                            .filtered_cell_text(row_index, *batch_column)
                                            .unwrap_or_else(|| "…".to_string());
                                        let text = self.formatted(&headers[column], text);
                                        let (rect, _) = table_row.col(|ui| {
                                            self.data_cell(ui, result_row, column, &text, look);
                                        });
                                        widths.push(rect.width());
                                        if column < pinned {
                                            cells.push(PinnedCell { rect, text, look });
                                        }
                                    }
                                    table_row.col(|_| {});
                                    frame.rows.push(PinnedRow {
                                        row: result_row,
                                        stripe: index % 2 == 0,
                                        current: current_row,
                                        selected: row_selected,
                                        gutter: gutter_rect,
                                        cells,
                                        widths,
                                    });
                                },
                            );
                        })
                })
            })
            .inner;
        self.grid_view_x = (
            output.state.clamped_offset().x,
            output.inner_rect.width() - gutter,
        );
        self.keep_dragged_widths(ui.ctx(), &headers, frame.drawn_widths());
        self.draw_pinned(ui, frame, &headers, table_area, output.inner.inner_rect);
        // The rows wholly in view: the scrollbar's thumb and its end.
        let visible = fully_visible(
            output.inner.state.clamped_offset().y,
            output.inner.inner_rect.height(),
            header_rows,
            ui_row_count(rows),
        )
        .map(|(first, last)| (first_result + first as u64, first_result + last as u64))
        .or(drawn);
        if let (Some(bar), Some((first, last)), Some((drawn_first, _))) =
            (scrollbar, visible, drawn)
        {
            if let Some(top) = row_scrollbar(ui, bar, bar_total.max(1), first, last) {
                self.jump_to_result(top.saturating_add((last - first) / 2));
                ui.ctx().request_repaint();
            } else if drawn_first == first_result
                && first_result > 0
                && pending_jump.is_none()
                && ui.rect_contains_pointer(table_area)
                && ui.input(|input| input.smooth_scroll_delta.y > 0.0)
            {
                // Scrolled up past the rows held: read the ones above (ADR 0012).
                self.jump_to_result(first_result - 1);
                ui.ctx().request_repaint();
            }
        }
        self.apply_header_action(ui.ctx());
        self.apply_cell_action(ui.ctx());
    }

    /// The egui table id for a grid with these column widths, and the id of the
    /// table it replaces, whose state egui should forget.
    ///
    /// egui keeps a resizable table's widths in its own memory and, once it has
    /// them, ignores the widths it is given. Keyed by the widths, the table
    /// starts afresh with the column layout's widths whenever they change, so the
    /// layout stays the one source: the Columns menu, Fit width and Reset show at
    /// once, and a width dragged in the grid (`keep_dragged_widths`) is the
    /// layout's from then on.
    pub(in crate::app) fn column_table_id(
        &mut self,
        slot: usize,
        widths: &[f32],
    ) -> (egui::Id, Option<egui::Id>) {
        let key = widths
            .iter()
            .map(|width| {
                u32::try_from(crate::cast::count(f64::from(width.round()))).unwrap_or(u32::MAX)
            })
            .collect::<Vec<_>>();
        let id = egui::Id::unique(("grid_columns", key));
        let previous = self.grid_table_ids[slot].replace(id);
        (id, previous.filter(|previous| *previous != id))
    }

    /// Takes the widths the user dragged in the grid into the column layout and
    /// saves them, once the mouse button is up.
    fn keep_dragged_widths(
        &mut self,
        ctx: &egui::Context,
        headers: &[Header],
        drawn: Option<Vec<f32>>,
    ) {
        let Some(drawn) = drawn else {
            return;
        };
        if ctx.input(|input| input.pointer.any_down()) {
            return;
        }
        let mut changed = false;
        for (header, width) in headers.iter().zip(drawn) {
            // An aggregate's columns are not the file's and keep no width.
            let Some(source) = header.source else {
                continue;
            };
            if (self.column_layout.width(source, INITIAL_COLUMN_WIDTH) - width).abs() > 0.5 {
                self.column_layout.set_width(source, width.round());
                changed = true;
            }
        }
        if changed {
            self.save_column_layout();
        }
    }

    /// Keeps how many rows the grid shows, less one, for Page Up and Page Down.
    fn note_page_rows(&mut self, height: f32) {
        let rows = crate::cast::count(f64::from(
            ((height - HEADER_HEIGHT) / ROW_HEIGHT).floor().max(2.0),
        ));
        self.grid_page_rows = rows - 1;
    }

    /// A cell's text in its column's number format, if it has one.
    fn formatted(&self, header: &Header, text: String) -> String {
        match header
            .source
            .and_then(|source| self.column_layout.number_format(source))
        {
            Some(format) if header.numeric => parquet_reader::value::format_number(&text, format),
            _ => text,
        }
    }

    /// The right-click menu of a data cell. It acts on the selected cell, which a
    /// right-click has just made this one.
    fn cell_menu(&mut self, response: &egui::Response) {
        response.context_menu(|ui| {
            ui.set_width(CELL_MENU_WIDTH);
            let unavailable = self.selected_cell_filter(false).err();
            let mut chosen = None;
            ui.add_enabled_ui(unavailable.is_none(), |ui| {
                if widgets::menu_item(ui, "Filter to this value", "").clicked() {
                    chosen = Some(CellAction::FilterTo);
                }
                if widgets::menu_item(ui, "Exclude this value", "").clicked() {
                    chosen = Some(CellAction::Exclude);
                }
                if self.active_filter().is_some() {
                    if widgets::menu_item(ui, "Add to filter: this value", "").clicked() {
                        chosen = Some(CellAction::AndFilterTo);
                    }
                    if widgets::menu_item(ui, "Add to filter: not this value", "").clicked() {
                        chosen = Some(CellAction::AndExclude);
                    }
                }
            });
            if let Some(reason) = &unavailable {
                widgets::menu_caption(ui, reason);
            }
            ui.separator();
            if widgets::menu_item(ui, "Copy cell", "Ctrl+C").clicked() {
                chosen = Some(CellAction::CopyCell);
            }
            if widgets::menu_item(ui, "Copy row", "").clicked() {
                chosen = Some(CellAction::CopyRow);
            }
            for (label, format) in [
                ("Copy as Markdown table", CopyFormat::Markdown),
                ("Copy as JSON", CopyFormat::Json),
                ("Copy as SQL IN list", CopyFormat::SqlList),
            ] {
                if widgets::menu_item(ui, label, "").clicked() {
                    chosen = Some(CellAction::CopyAs(format));
                }
            }
            if chosen.is_some() {
                self.cell_action = chosen;
                ui.close();
            }
        });
    }

    /// No dataset: opening, failed to open, or nothing chosen yet.
    fn show_closed_state(&mut self, ui: &mut egui::Ui) {
        let mut browse = false;
        let mut browse_folder = false;
        let mut open = None;
        let mut import_options = None;
        // A file (not a folder) that failed to open may need other import
        // options: another delimiter or encoding, or read as CSV or JSON.
        let failed_file = self
            .failed_path
            .clone()
            .filter(|path| parquet_reader::is_remote(path) || path.extension().is_some());
        // Without an extension it was opened as a folder (no disk check per frame).
        let failed_folder = self.failed_path.is_some() && failed_file.is_none();
        let recent = self
            .session
            .recent_files
            .iter()
            .take(RECENT_ON_START)
            .cloned()
            .collect::<Vec<_>>();
        widgets::placeholder(ui, |ui| match &self.grid.loading {
            LoadState::Opening => {
                widgets::spinner(ui, None);
                ui.heading("Opening…");
                let format = self
                    .opening_path
                    .as_deref()
                    .map_or(parquet_reader::FileFormat::Parquet, |path| {
                        parquet_reader::FileFormat::from_path(path)
                    });
                let detail = match format {
                    parquet_reader::FileFormat::Parquet => {
                        "Reading the Parquet footers.".to_string()
                    }
                    format => format!(
                        "Reading the {} file into a temporary Parquet file, so it can be \
                         filtered and sorted. The status bar shows how far it has got.",
                        format.name()
                    ),
                };
                ui.label(RichText::new(detail).color(theme::muted()));
            }
            LoadState::Error(error) => {
                ui.heading("This could not be opened");
                widgets::error(ui, error);
                ui.horizontal(|ui| {
                    if failed_folder {
                        browse_folder = widgets::primary_button(
                            ui,
                            Some(Icon::Folder),
                            "Choose another folder",
                        )
                        .clicked();
                        browse = widgets::tool_button(ui, Some(Icon::Columns), "Open file…", false)
                            .on_hover_text("Ctrl+O")
                            .clicked();
                    } else {
                        browse =
                            widgets::primary_button(ui, Some(Icon::Columns), "Choose another file")
                                .clicked();
                        browse_folder =
                            widgets::tool_button(ui, Some(Icon::Folder), "Open folder…", false)
                                .on_hover_text("Ctrl+Shift+O")
                                .clicked();
                    }
                });
                if let Some(path) = &failed_file
                    && ui
                        .button("Import options…")
                        .on_hover_text(
                            "Read it as CSV or JSON, with another delimiter, encoding or \
                             header line, or every column as text",
                        )
                        .clicked()
                {
                    import_options = Some(path.clone());
                }
                if let Some(path) = recent_buttons(ui, &recent, self.failed_path.as_deref()) {
                    open = Some(path);
                }
            }
            _ => {
                let (mark, _) =
                    ui.allocate_exact_size(egui::vec2(40.0, 36.0), egui::Sense::hover());
                widgets::logo(ui, mark.center(), 2.2);
                ui.heading("Open a data file or folder");
                ui.label(
                    RichText::new(
                        "Parquet, CSV, JSON, Arrow/Feather or Excel. Drop files or folders on this \
                         window; a folder of Parquet files opens as one table.",
                    )
                    .color(theme::muted()),
                );
                ui.horizontal(|ui| {
                    browse = widgets::primary_button(ui, Some(Icon::Columns), "Open file…")
                        .on_hover_text("Ctrl+O")
                        .clicked();
                    browse_folder =
                        widgets::tool_button(ui, Some(Icon::Folder), "Open folder…", false)
                            .on_hover_text(
                                "Every Parquet file in a folder as one table (Ctrl+Shift+O)",
                            )
                            .clicked();
                });
                if let Some(path) = recent_buttons(ui, &recent, None) {
                    open = Some(path);
                }
            }
        });
        if browse {
            self.pick_file();
        }
        if browse_folder {
            self.pick_folder();
        }
        if let Some(path) = import_options {
            self.open_import_dialog(path);
        }
        if let Some(path) = open {
            self.open_path(path);
        }
    }

    pub(in crate::app) fn handle_grid_keyboard(&mut self, ctx: &egui::Context, first_row: u64) {
        if ctx.egui_wants_keyboard_input() || self.grid.rows == 0 || self.grid.columns == 0 {
            return;
        }
        let page = self.page_rows();
        let (row_delta, column_delta, home, end, copy) = ctx.input(|input| {
            let row_delta = if input.key_pressed(egui::Key::ArrowUp) {
                -1
            } else if input.key_pressed(egui::Key::ArrowDown) {
                1
            } else if input.key_pressed(egui::Key::PageUp) {
                -page
            } else if input.key_pressed(egui::Key::PageDown) {
                page
            } else {
                0
            };
            let column_delta = if input.key_pressed(egui::Key::ArrowLeft) {
                -1
            } else if input.key_pressed(egui::Key::ArrowRight) {
                1
            } else {
                0
            };
            (
                row_delta,
                column_delta,
                input.key_pressed(egui::Key::Home),
                input.key_pressed(egui::Key::End),
                input.modifiers.command && input.key_pressed(egui::Key::C),
            )
        });
        if copy {
            self.copy_selection(ctx, false);
            return;
        }
        if row_delta == 0 && column_delta == 0 && !home && !end {
            return;
        }
        if self.filtered.is_none() && !home && !end {
            self.grid.move_selection(
                row_delta,
                column_delta,
                ctx.input(|input| input.modifiers.shift),
            );
            if let Some((row, _)) = self.grid.selection {
                self.reveal_row = Some(row);
                if let Some(page) = self.grid.page_for_row(row) {
                    self.request_page(page);
                }
            }
            return;
        }
        let (row, column) = self.grid.selection.unwrap_or((first_row, 0));
        // A result reaches past the rows held: its first row, and its last once
        // its size is known (ADR 0012).
        let (first, last_row) = match &self.filtered {
            Some(filtered) => (
                0,
                filtered
                    .total()
                    .unwrap_or_else(|| filtered.received_rows())
                    .saturating_sub(1),
            ),
            None => (
                first_row,
                first_row.saturating_add(self.grid.rows.saturating_sub(1)),
            ),
        };
        let target_row = if home {
            first
        } else if end {
            last_row
        } else {
            row.saturating_add_signed(row_delta).clamp(first, last_row)
        };
        let target_column = column
            .saturating_add_signed(crate::state::saturating_isize(column_delta))
            .min(self.grid.columns.saturating_sub(1));
        if self
            .filtered
            .as_ref()
            .is_some_and(|filtered| !filtered.holds(target_row))
        {
            self.jump_to_result(target_row);
            return;
        }
        self.reveal_row = Some(target_row);
        let extend = ctx.input(|input| input.modifiers.shift);
        if extend {
            self.grid.extend_selection(target_row, target_column);
        } else {
            self.grid.select(target_row, target_column);
        }
        if self.filtered.is_none()
            && let Some(page) = self.grid.page_for_row(target_row)
        {
            self.request_page(page);
        }
    }
    /// Where `column` is among the sort keys (0 = most significant), and its direction.
    fn sort_direction(&self, column: usize) -> Option<(usize, SortDirection)> {
        self.sort_keys()
            .iter()
            .enumerate()
            .find(|(_, key)| key.column == column)
            .map(|(index, key)| (index, key.direction))
    }

    /// Draws one header row and returns where its cells went.
    fn render_headers(
        &mut self,
        mut row: egui_extras::TableRow<'_, '_>,
        headers: &[Header],
    ) -> HeaderRects {
        let (gutter, _) = row.col(|ui| {
            let (rect, _) = ui.allocate_exact_size(ui.max_rect().size(), egui::Sense::hover());
            header_fill(ui, rect, false);
        });
        let selected_column = self.grid.selection.map(|(_, column)| column);
        let cells = headers
            .iter()
            .enumerate()
            .map(|(column, header)| {
                row.col(|ui| self.header_cell(ui, column, header, selected_column))
                    .0
            })
            .collect();
        row.col(|ui| header_fill(ui, ui.max_rect(), false));
        HeaderRects { gutter, cells }
    }

    /// One column header: name, sort arrow and type; click selects the column,
    /// right-click opens its menu.
    fn header_cell(
        &mut self,
        ui: &mut egui::Ui,
        column: usize,
        header: &Header,
        selected_column: Option<usize>,
    ) {
        let (rect, response) = ui.allocate_exact_size(ui.max_rect().size(), egui::Sense::click());
        response.widget_info(|| {
            egui::WidgetInfo::labeled(egui::Role::Button, ui.is_enabled(), &header.name)
        });
        header_fill(ui, rect, response.hovered());
        if selected_column == Some(column) {
            // Marks the column the Inspector describes.
            ui.painter().hline(
                rect.x_range(),
                rect.bottom() - 1.0,
                egui::Stroke::new(2.0_f32, theme::accent()),
            );
        }
        let pad = Spacing::Md.px();
        let name = ui.painter_at(rect.shrink2(egui::vec2(pad, 0.0))).text(
            egui::pos2(rect.left() + pad, rect.center().y),
            egui::Align2::LEFT_CENTER,
            &header.name,
            theme::strong(12.5),
            theme::text(),
        );
        let mut used = name.right();
        if self.filtered_columns().contains(&header.name) && used + 18.0 < rect.right() {
            widgets::icon(
                ui,
                egui::pos2(used + 10.0, rect.center().y),
                Icon::Filter,
                theme::accent(),
            );
            used += 18.0;
        }
        if let Some((order, direction)) =
            header.source.and_then(|source| self.sort_direction(source))
            && used + 18.0 < rect.right()
        {
            widgets::icon(
                ui,
                egui::pos2(used + 10.0, rect.center().y),
                match direction {
                    SortDirection::Ascending => Icon::ArrowUp,
                    SortDirection::Descending => Icon::ArrowDown,
                },
                theme::accent(),
            );
            used += 18.0;
            // With several keys, a small number says which one this is.
            if self.sort_keys().len() > 1 && used + 10.0 < rect.right() {
                let number = ui.painter().text(
                    egui::pos2(used - 2.0, rect.center().y),
                    egui::Align2::LEFT_CENTER,
                    (order + 1).to_string(),
                    theme::small(),
                    theme::accent(),
                );
                used = number.right() + 2.0;
            }
        }
        if self.show_column_types {
            // The name wins: the type label is cut on the left when space is short.
            let room = rect.with_min_x(used + pad).with_max_x(rect.right() - pad);
            let label =
                ui.painter()
                    .layout_no_wrap(header.data_type.clone(), theme::small(), header.color);
            // A cut-off label is noise; the tooltip still names the type.
            if label.size().x <= room.width() {
                ui.painter().galley(
                    egui::pos2(
                        room.right() - label.size().x,
                        room.center().y - label.size().y / 2.0,
                    ),
                    label,
                    header.color,
                );
            }
        }
        let response = response.on_hover_text(format!(
            "{}\n{}\nClick to select, right-click for more",
            header.name, header.data_type,
        ));
        if response.clicked() {
            self.header_action = Some(HeaderAction::Select(column));
        }
        response.context_menu(|ui| {
            ui.set_width(HEADER_MENU_WIDTH);
            let mut chosen = None;
            if let Some(source) = header.source {
                // The common actions are rows of their own; the rest sit in
                // three submenus: Analyze, Number format and Column.
                for (label, direction) in [
                    ("Sort ascending", SortDirection::Ascending),
                    ("Sort descending", SortDirection::Descending),
                ] {
                    if widgets::menu_item(ui, label, "").clicked() {
                        chosen = Some(HeaderAction::Sort(source, direction));
                    }
                }
                // Once something is sorted, this column can break its ties.
                let keys = self.sort_keys();
                if !keys.is_empty() && !(keys.len() == 1 && keys[0].column == source) {
                    widgets::submenu(ui, "Then by", HEADER_MENU_WIDTH, |ui| {
                        for (label, direction) in [
                            ("Ascending", SortDirection::Ascending),
                            ("Descending", SortDirection::Descending),
                        ] {
                            if widgets::menu_item(ui, label, "").clicked() {
                                chosen = Some(HeaderAction::ThenSort(source, direction));
                            }
                        }
                    })
                    .on_hover_text("Sort ties by this column too");
                }
                ui.separator();
                if header.filterable
                    && widgets::menu_item(ui, "Filter…", "")
                        .on_hover_text("Choose values, a range or a text to keep")
                        .clicked()
                {
                    chosen = Some(HeaderAction::Filter(source));
                }
                widgets::submenu(ui, "Analyze", HEADER_MENU_WIDTH, |ui| {
                    if header.filterable
                        && widgets::menu_item(ui, "Summarize by this column", "")
                            .on_hover_text("Count rows or add up values for each of its values")
                            .clicked()
                    {
                        chosen = Some(HeaderAction::Summarize(header.name.clone()));
                    }
                    if widgets::menu_item(ui, "Count values", "")
                        .on_hover_text("Each value and how many rows hold it, as a SQL query")
                        .clicked()
                    {
                        chosen = Some(HeaderAction::CountValues(source));
                    }
                    if widgets::menu_item(ui, "Profile column", "").clicked() {
                        chosen = Some(HeaderAction::Profile(source));
                    }
                    if widgets::menu_item(ui, "Add a column with a formula…", "")
                        .on_hover_text("A new column calculated from this one and others")
                        .clicked()
                    {
                        chosen = Some(HeaderAction::AddColumn(source));
                    }
                    if header.summable {
                        let ordered = !self.analysis_order().is_empty();
                        ui.separator();
                        widgets::menu_caption(ui, "As a SQL query");
                        for analysis in crate::analysis::Analysis::ALL {
                            let enabled = ordered || !analysis.needs_order();
                            let item = ui
                                .add_enabled_ui(enabled, |ui| {
                                    widgets::menu_item(ui, analysis.label(), "")
                                })
                                .inner;
                            let item = if enabled {
                                item
                            } else {
                                item.on_disabled_hover_text(
                                    "Rows need an order: sort the grid by a column first",
                                )
                            };
                            if item.clicked() {
                                chosen = Some(HeaderAction::Analyze(source, analysis));
                            }
                        }
                    }
                });
                if header.numeric {
                    // Only what the grid shows; copy and export keep every digit.
                    widgets::submenu(ui, "Number format", HEADER_MENU_WIDTH, |ui| {
                        let current = self.column_layout.number_format(source).unwrap_or_default();
                        let mut format = current;
                        ui.horizontal(|ui| {
                            ui.add_space(Spacing::Sm.px());
                            if let Some(decimals) = widgets::segmented(
                                ui,
                                current.decimals,
                                &[
                                    (None, "As is", true),
                                    (Some(0), "0", true),
                                    (Some(2), ".00", true),
                                    (Some(4), ".0000", true),
                                ],
                            ) {
                                format.decimals = decimals;
                            }
                        });
                        ui.horizontal(|ui| {
                            ui.add_space(Spacing::Sm.px());
                            widgets::switch(ui, &mut format.thousands, "1,000 separators");
                        });
                        if format != current {
                            chosen = Some(HeaderAction::NumberFormat(source, format));
                        }
                    });
                }
                ui.separator();
                if widgets::menu_item(ui, "Hide column", "").clicked() {
                    chosen = Some(HeaderAction::Hide(source));
                }
                widgets::submenu(ui, "Column", HEADER_MENU_WIDTH, |ui| {
                    if widgets::menu_item(ui, "Fit width", "").clicked() {
                        chosen = Some(HeaderAction::Fit(source));
                    }
                    if widgets::menu_item(ui, "Pin columns up to here", "").clicked() {
                        chosen = Some(HeaderAction::Pin(column + 1));
                    }
                    if self.pinned_columns() > 0
                        && widgets::menu_item(ui, "Unpin columns", "").clicked()
                    {
                        chosen = Some(HeaderAction::Pin(0));
                    }
                    if widgets::menu_item(ui, "Copy name", "").clicked() {
                        chosen = Some(HeaderAction::CopyName(header.name.clone()));
                    }
                });
            } else if widgets::menu_item(ui, "Copy name", "").clicked() {
                chosen = Some(HeaderAction::CopyName(header.name.clone()));
            }
            if chosen.is_some() {
                self.header_action = chosen;
                ui.close();
            }
        });
    }

    /// One data cell: draws it and handles clicks and its right-click menu.
    fn data_cell(
        &mut self,
        ui: &mut egui::Ui,
        row: u64,
        column: usize,
        text: &str,
        look: CellLook,
    ) {
        let response = cell_value(ui, text, look);
        if response.clicked() && ui.input(|input| input.modifiers.shift) {
            self.grid.extend_selection(row, column);
        } else if response.clicked() || response.secondary_clicked() {
            self.grid.select(row, column);
        }
        self.cell_menu(&response);
    }

    /// Which sides of a cell lie on the selection's outline.
    fn selection_edges(&self, row: u64, column: usize) -> [bool; 4] {
        self.grid
            .selection_range
            .map_or([false; 4], |range| range.edges(row, column))
    }

    /// Draws the row numbers and pinned columns again at the left edge of the
    /// grid, over the columns that scrolled under them. Nothing is drawn while the
    /// grid is not scrolled sideways: the real cells are already in place.
    fn draw_pinned(
        &mut self,
        ui: &mut egui::Ui,
        frame: PinnedFrame,
        headers: &[Header],
        area: egui::Rect,
        body: egui::Rect,
    ) {
        let Some(gutter_left) = frame
            .rows
            .first()
            .map(|row| row.gutter.left())
            .or_else(|| frame.header.as_ref().map(|header| header.gutter.left()))
        else {
            return;
        };
        let shift = egui::vec2(area.left() - gutter_left, 0.0);
        if shift.x < 0.5 {
            return;
        }
        // Pinned columns never cover most of the grid.
        let limit = area.left() + area.width() * MAX_PINNED_SHARE;
        let fits = |rect: &egui::Rect| rect.right() + shift.x <= limit;
        let body_clip = egui::Rect::from_x_y_ranges(area.x_range(), body.y_range());
        let mut right = area.left();
        // The edge line stops at the last drawn row, not at the bottom of the area.
        let mut bottom = frame
            .header
            .as_ref()
            .map_or(area.top(), |header| header.gutter.bottom());
        for row in frame.rows {
            let gutter = row.gutter.translate(shift);
            bottom = bottom.max(gutter.bottom());
            let cells = row
                .cells
                .into_iter()
                .take_while(|cell| fits(&cell.rect))
                .collect::<Vec<_>>();
            let strip_right = cells
                .last()
                .map_or(gutter.right(), |cell| cell.rect.right() + shift.x);
            right = right.max(strip_right);
            ui.painter_at(body_clip).rect_filled(
                egui::Rect::from_x_y_ranges(gutter.left()..=strip_right, gutter.y_range()),
                0.0,
                if row.stripe {
                    theme::stripe()
                } else {
                    theme::background()
                },
            );
            let mut number_click = None;
            pinned_scope(ui, gutter, body_clip, ("pinned_gutter", row.row), |ui| {
                number_click = row_click(row_number(ui, row.row, row.current, row.selected), ui);
            });
            if let Some(extend) = number_click {
                self.grid.select_row(row.row, extend);
            }
            for (column, cell) in cells.iter().enumerate() {
                let rect = cell.rect.translate(shift);
                pinned_scope(
                    ui,
                    rect,
                    body_clip,
                    ("pinned_cell", row.row, column),
                    |ui| {
                        self.data_cell(ui, row.row, column, &cell.text, cell.look);
                    },
                );
            }
        }
        if let Some(header) = frame.header {
            let clip = if frame.header_in_body {
                body_clip
            } else {
                egui::Rect::from_x_y_ranges(area.x_range(), header.gutter.y_range())
            };
            let gutter = header.gutter.translate(shift);
            pinned_scope(ui, gutter, clip, "pinned_header_gutter", |ui| {
                header_fill(ui, gutter, false);
            });
            let selected_column = self.grid.selection.map(|(_, column)| column);
            let pinned = self.pinned_columns();
            for (column, rect) in header.cells.iter().enumerate().take(pinned) {
                if !fits(rect) {
                    break;
                }
                right = right.max(rect.right() + shift.x);
                pinned_scope(
                    ui,
                    rect.translate(shift),
                    clip,
                    ("pinned_header", column),
                    |ui| {
                        self.header_cell(ui, column, &headers[column], selected_column);
                    },
                );
            }
        }
        // The edge the other columns slide under.
        ui.painter().vline(
            right,
            area.top()..=bottom.min(body.bottom()),
            egui::Stroke::new(1.0_f32, theme::border()),
        );
    }

    /// The find bar above the grid.
    fn show_find_bar(&mut self, ui: &mut egui::Ui) {
        let mut search = None;
        let mut close = false;
        let mut show_matches = false;
        egui::Frame::new()
            .fill(theme::panel())
            .inner_margin(Spacing::Md.symmetric(Spacing::Sm))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = Spacing::Sm.px();
                    let response = ui.add(
                        egui::TextEdit::singleline(&mut self.find.query)
                            .id(find_box_id())
                            .desired_width(FIND_BOX_WIDTH)
                            .hint_text("Find in the file"),
                    );
                    if std::mem::take(&mut self.find.focus) {
                        response.request_focus();
                    }
                    if response.changed() {
                        self.find.resume = None;
                        self.find.message = None;
                        self.find.cancel_search();
                    }
                    if response.lost_focus() {
                        if ui.input(|input| input.key_pressed(egui::Key::Enter)) {
                            search = Some(ui.input(|input| input.modifiers.shift));
                            // Keep typing or pressing Enter for the next match.
                            response.request_focus();
                        } else if ui.input(|input| input.key_pressed(egui::Key::Escape)) {
                            close = true;
                        }
                    }
                    if widgets::tool_button(ui, Some(Icon::ArrowUp), "", false)
                        .on_hover_text("Previous match (Shift+Enter)")
                        .clicked()
                    {
                        search = Some(true);
                    }
                    if widgets::tool_button(ui, Some(Icon::ArrowDown), "", false)
                        .on_hover_text("Next match (Enter, F3)")
                        .clicked()
                    {
                        search = Some(false);
                    }
                    show_matches = ui
                        .add_enabled(
                            !self.find.query.trim().is_empty(),
                            egui::Button::new("Show matching rows"),
                        )
                        .on_hover_text(
                            "Filter to the rows where any column contains this text \
                             (* contains …)",
                        )
                        .clicked();
                    if let Some(message) = &self.find.message {
                        ui.label(
                            RichText::new(message)
                                .font(theme::small())
                                .color(theme::text()),
                        );
                    }
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if widgets::tool_button(ui, Some(Icon::Close), "", false)
                            .on_hover_text("Close (Esc)")
                            .clicked()
                        {
                            close = true;
                        }
                        ui.add(
                            egui::Label::new(
                                RichText::new(
                                    "Looks at the loaded rows first, then the whole file; in a filter, sort or SQL result, only at its loaded rows.",
                                )
                                .font(theme::small())
                                .color(theme::muted()),
                            )
                            .truncate(),
                        );
                    });
                });
            });
        if let Some(backwards) = search {
            self.find_next(backwards);
        }
        if show_matches {
            self.show_find_matches();
        }
        if close {
            self.find.cancel_search();
            self.find = Default::default();
        }
    }
}

const SCROLLBAR_WIDTH: f32 = 12.0;

/// One button per recent file or folder, leaving out `skip` (the one that just
/// failed). Returns the one clicked.
fn recent_buttons(
    ui: &mut egui::Ui,
    recent: &[PathBuf],
    skip: Option<&std::path::Path>,
) -> Option<PathBuf> {
    let mut open = None;
    for path in recent.iter().filter(|path| Some(path.as_path()) != skip) {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if widgets::tool_button(ui, Some(Icon::History), &name, false)
            .on_hover_text(path.display().to_string())
            .clicked()
        {
            open = Some(path.clone());
        }
    }
    open
}
/// `PaviApp::grid_table_ids` slot of the file's grid.
const FILE_TABLE: usize = 0;
/// `PaviApp::grid_table_ids` slot of a filter, sort or SQL result's grid.
const RESULT_TABLE: usize = 1;

/// A data column of the grid: `width` wide, resizable within `ColumnLayout`'s range.
/// Clipped, because cells cut their own text: egui would otherwise let a column
/// shrink only a few pixels per frame while its edge is dragged.
fn data_column(width: f32) -> Column {
    Column::initial(width)
        .range(MIN_COLUMN_WIDTH..=MAX_COLUMN_WIDTH)
        .clip(true)
}

/// Id of the find box, so Ctrl+Shift+F can focus it.
pub fn find_box_id() -> egui::Id {
    egui::Id::unique("find_box")
}

/// Where this frame's header cells were drawn.
struct HeaderRects {
    gutter: egui::Rect,
    cells: Vec<egui::Rect>,
}

/// What was drawn this frame in the columns that stay put, to draw again over
/// the scrolled columns.
#[derive(Default)]
struct PinnedFrame {
    header: Option<HeaderRects>,
    /// The header is a scrolling row (not pinned to the top).
    header_in_body: bool,
    rows: Vec<PinnedRow>,
}

impl PinnedFrame {
    /// The data columns' widths as drawn this frame, from the header or the
    /// first row drawn.
    fn drawn_widths(&self) -> Option<Vec<f32>> {
        self.header
            .as_ref()
            .map(|header| header.cells.iter().map(egui::Rect::width).collect())
            .or_else(|| self.rows.first().map(|row| row.widths.clone()))
    }
}

struct PinnedRow {
    row: u64,
    /// egui striped this row.
    stripe: bool,
    current: bool,
    /// Every cell of the row is selected.
    selected: bool,
    gutter: egui::Rect,
    cells: Vec<PinnedCell>,
    /// Width of every data column in this row, as egui laid it out.
    widths: Vec<f32>,
}

struct PinnedCell {
    rect: egui::Rect,
    text: String,
    look: CellLook,
}

/// Runs `body` in a child Ui covering `rect`, clipped to `clip`, with a stable id.
fn pinned_scope(
    ui: &mut egui::Ui,
    rect: egui::Rect,
    clip: egui::Rect,
    id: impl std::hash::Hash + std::fmt::Debug,
    body: impl FnOnce(&mut egui::Ui),
) {
    ui.scope_builder(egui::UiBuilder::new().max_rect(rect).id_salt(id), |ui| {
        ui.set_clip_rect(clip.intersect(rect));
        body(ui);
    });
}

/// PAVI's scrollbar for windowed grids. It shows the drawn rows `first..=last`
/// within all `total` rows and, when clicked or dragged, returns the row to show
/// at the top of the view.
/// The first and last data rows (counted from 0, the header row left out)
/// wholly inside a table body `height` tall scrolled to `offset`, of `rows`
/// data rows; `None` when no row fits. egui draws more: the row partly hidden
/// at the top and one just below the view.
pub(in crate::app) fn fully_visible(
    offset: f32,
    height: f32,
    header_rows: usize,
    rows: usize,
) -> Option<(usize, usize)> {
    // Layout rounding can leave a row a fraction of a pixel out.
    const SLACK: f32 = 0.5;
    let first = crate::cast::index(f64::from(((offset - SLACK) / ROW_HEIGHT).ceil()));
    let end = crate::cast::index(f64::from(((offset + height + SLACK) / ROW_HEIGHT).floor()));
    let first = first.saturating_sub(header_rows);
    let end = end.saturating_sub(header_rows).min(rows);
    (end > first).then(|| (first, end - 1))
}

pub(in crate::app) fn row_scrollbar(
    ui: &mut egui::Ui,
    rect: egui::Rect,
    total: u64,
    first: u64,
    last: u64,
) -> Option<u64> {
    let response = ui.interact(
        rect,
        ui.scope_id().with("pavi_row_scrollbar"),
        egui::Sense::click_and_drag(),
    );
    let visible = (last.saturating_sub(first) + 1).clamp(1, total.max(1));
    let max_top = total.saturating_sub(visible);
    let track = rect.shrink2(egui::vec2(2.0, 2.0));
    let thumb_height = (track.height() * crate::cast::narrow(visible as f64 / total.max(1) as f64))
        .max(24.0)
        .min(track.height());
    let travel = (track.height() - thumb_height).max(1.0);
    let position = if max_top == 0 {
        0.0
    } else {
        first.min(max_top) as f64 / max_top as f64
    };
    let thumb = egui::Rect::from_min_size(
        egui::pos2(
            track.left(),
            track.top() + travel * crate::cast::narrow(position),
        ),
        egui::vec2(track.width(), thumb_height),
    );
    let painter = ui.painter_at(rect);
    let active = response.hovered() || response.dragged();
    painter.rect_filled(
        thumb,
        4.0,
        if active {
            theme::muted()
        } else {
            theme::border()
        },
    );
    let response = response.on_hover_text(format!(
        "Rows {}–{} of {}",
        theme::number(first + 1),
        theme::number(last + 1),
        theme::number(total)
    ));
    if !(response.dragged() || response.clicked()) {
        return None;
    }
    let pointer = response.interact_pointer_pos()?;
    let fraction = ((pointer.y - track.top() - thumb_height / 2.0) / travel).clamp(0.0, 1.0);
    Some(crate::cast::count(
        (f64::from(fraction) * max_top as f64).round(),
    ))
}

/// Width of the row-number gutter: wide enough for the last row number.
fn row_number_width(rows: u64) -> f32 {
    let digits = rows.max(1).ilog10() + 1;
    (digits as f32 * 7.0 + 20.0).max(44.0)
}

/// Text color of a type label, by type family.
fn type_color(data_type: &arrow_schema::DataType) -> egui::Color32 {
    super::inspector::type_color(data_type)
}

fn header_fill(ui: &egui::Ui, rect: egui::Rect, hovered: bool) {
    let painter = ui.painter();
    painter.rect_filled(
        rect,
        0.0,
        if hovered {
            theme::hover()
        } else {
            theme::header()
        },
    );
    let line = egui::Stroke::new(1.0_f32, theme::border());
    painter.vline(rect.right(), rect.y_range(), line);
    painter.hline(rect.x_range(), rect.bottom(), line);
}

/// A click on a row number: `Some(extend)`, where Shift extends the
/// selection over the rows in between.
fn row_click(response: egui::Response, ui: &egui::Ui) -> Option<bool> {
    response
        .clicked()
        .then(|| ui.input(|input| input.modifiers.shift))
}

/// The row-number gutter cell. A click on it selects the whole row.
fn row_number(ui: &mut egui::Ui, row: u64, current: bool, selected: bool) -> egui::Response {
    // Allocated, not only painted, so the table reports where the cell is.
    let (rect, response) = ui.allocate_exact_size(ui.max_rect().size(), egui::Sense::click());
    let painter = ui.painter_at(rect);
    if selected {
        painter.rect_filled(rect, 0.0, theme::selected());
    } else if current {
        painter.rect_filled(rect, 0.0, theme::header());
    }
    painter.vline(
        rect.right(),
        rect.y_range(),
        egui::Stroke::new(1.0_f32, theme::border()),
    );
    painter.text(
        egui::pos2(rect.right() - Spacing::Md.px(), rect.center().y),
        egui::Align2::RIGHT_CENTER,
        (row + 1).to_string(),
        theme::small(),
        if current || selected {
            theme::text()
        } else {
            theme::muted()
        },
    );
    response.on_hover_text("Select the row (Shift+click: the rows up to here)")
}

/// How one data cell is drawn.
#[derive(Clone, Copy)]
struct CellLook {
    /// The cell is part of the selection.
    selected: bool,
    /// Its sides on the selection's outline: left, right, top, bottom.
    edges: [bool; 4],
    /// The cell is in the row of the selected cell.
    current_row: bool,
    /// Right-align, so digits line up.
    numeric: bool,
}

fn cell_value(ui: &mut egui::Ui, text: &str, look: CellLook) -> egui::Response {
    let (rect, response) = ui.allocate_exact_size(ui.max_rect().size(), egui::Sense::click());
    response.widget_info(|| {
        egui::WidgetInfo::selected(egui::Role::Button, ui.is_enabled(), look.selected, text)
    });
    let painter = ui.painter_at(rect);
    if look.selected {
        painter.rect_filled(rect, 0.0, theme::selected());
    } else if look.current_row {
        painter.rect_filled(rect, 0.0, theme::header());
    }
    painter.vline(
        rect.right(),
        rect.y_range(),
        egui::Stroke::new(1.0_f32, theme::grid_line()),
    );
    if look.selected {
        // Only the selection's outline: a row or range reads as one block.
        let edge = rect.shrink(0.5);
        let stroke = egui::Stroke::new(1.0_f32, theme::accent());
        let [left, right, top, bottom] = look.edges;
        if left {
            painter.vline(edge.left(), edge.y_range(), stroke);
        }
        if right {
            painter.vline(edge.right(), edge.y_range(), stroke);
        }
        if top {
            painter.hline(edge.x_range(), edge.top(), stroke);
        }
        if bottom {
            painter.hline(edge.x_range(), edge.bottom(), stroke);
        }
    }
    let pad = Spacing::Md.px();
    let color = match text {
        "null" => theme::muted(),
        "…" => theme::disabled(),
        _ => theme::text(),
    };
    // Text wider than the cell ends in "…", so a right-aligned number keeps
    // its first digits instead of losing them to the cell's left edge.
    let mut job = egui::text::LayoutJob::single_section(
        text.to_owned(),
        egui::TextFormat::simple(theme::body(), color),
    );
    job.wrap = egui::text::TextWrapping::truncate_at_width((rect.width() - pad * 2.0).max(0.0));
    let galley = ui.painter().layout_job(job);
    let x = if look.numeric {
        rect.right() - pad - galley.size().x
    } else {
        rect.left() + pad
    };
    let elided = galley.elided;
    painter.galley(
        egui::pos2(x, rect.center().y - galley.size().y / 2.0),
        galley,
        color,
    );
    if elided {
        response.on_hover_text(text)
    } else {
        response
    }
}
