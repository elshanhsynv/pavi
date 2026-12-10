use super::super::*;
use super::{
    spacing::Spacing,
    theme,
    widgets::{self, Icon},
};

/// Columns listed on the View menu's Sort and Columns pages; narrow the search to reach the rest.
const MENU_COLUMNS: usize = 128;
/// Below this window width the Sort, Columns and Export buttons drop their labels,
/// so the filter box keeps a usable width.
const COMPACT_BAR_WIDTH: f32 = 1_100.0;
/// Characters of the file name shown in the top bar.
const FILE_LABEL_CHARS: usize = 36;
/// Characters of a recent file's folder shown in the file menu.
const FOLDER_HINT_CHARS: usize = 26;
/// The box the PAVI mark is painted in, at the left of the top bar.
const MARK_SIZE: f32 = 24.0;

/// Where the View menu keeps its page in egui's memory.
const VIEW_MENU_PAGE: &str = "view_menu_page";

/// The page the View menu shows; remembered while the app runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::app) enum ViewPage {
    #[default]
    Sort,
    Columns,
    Steps,
}

impl PaviApp {
    /// The one bar above the data: file, workspace, filter, then the View, Analyze
    /// and Export menus, the Inspector toggle, the main menu and the window controls.
    pub(in crate::app) fn show_top_bar(&mut self, ctx: &egui::Context) {
        let available = self.toolbar_availability();
        let compact = ctx.screen_rect().width() < COMPACT_BAR_WIDTH;
        let label = |text: &'static str| if compact { "" } else { text };
        egui::TopBottomPanel::top("top_bar")
            .exact_height(theme::BAR_HEIGHT)
            .frame(
                egui::Frame::new()
                    .fill(theme::panel())
                    .inner_margin(egui::Margin {
                        left: Spacing::Md as i8,
                        ..egui::Margin::ZERO
                    }),
            )
            .show(ctx, |ui| {
                // The bar itself moves the window; controls drawn after it sit on top.
                let drag = ui.interact(
                    ui.max_rect(),
                    ui.id().with("window_drag"),
                    egui::Sense::click_and_drag(),
                );
                if drag.drag_started() {
                    ctx.send_viewport_cmd(egui::ViewportCommand::StartDrag);
                }
                if drag.double_clicked() {
                    toggle_maximized(ctx);
                }
                ui.horizontal_centered(|ui| {
                    ui.spacing_mut().item_spacing.x = Spacing::Xs.px();
                    // GNOME's header bar: roomier buttons, switches and filter box.
                    ui.spacing_mut().interact_size.y = theme::HEADER_CONTROL_HEIGHT;
                    let (mark, _) =
                        ui.allocate_exact_size(egui::Vec2::splat(MARK_SIZE), egui::Sense::hover());
                    widgets::logo(ui, mark.center(), 1.0);
                    self.file_menu(ui);
                    widgets::divider(ui);
                    if let Some(workspace) = widgets::segmented(
                        ui,
                        self.workspace,
                        &[
                            (Workspace::Grid, "Grid", true),
                            (
                                Workspace::Sql,
                                "SQL",
                                available.enabled(ToolbarCommand::Sql),
                            ),
                        ],
                    ) {
                        self.workspace = workspace;
                    }
                    widgets::divider(ui);
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if !native_window_frame() {
                            self.window_controls(ui);
                            ui.add_space(Spacing::Sm.px());
                        }
                        self.main_menu(ui);
                        self.inspector_toggle(ui, available);
                        widgets::divider(ui);
                        ui.add_enabled_ui(available.enabled(ToolbarCommand::Export), |ui| {
                            widgets::menu(
                                ui,
                                "export",
                                Some(Icon::Export),
                                label("Export"),
                                false,
                                250.0,
                                |ui| {
                                    self.export_menu(ui);
                                },
                            )
                            .on_hover_text("Export or copy");
                        });
                        self.analyze_menu(ui, available, label("Analyze"));
                        ui.add_enabled_ui(self.dataset.is_some(), |ui| {
                            self.view_menu(ui, label("View"));
                        });
                        ui.add_space(Spacing::Sm.px());
                        self.filter_box(ui, available);
                    });
                });
            });
        self.show_tab_strip(ctx);
        if let Some(notice) = self.notice.clone() {
            let mut dismiss = false;
            let mut open_logs = false;
            egui::TopBottomPanel::top("notice")
                .frame(
                    egui::Frame::new()
                        .fill(theme::panel())
                        .inner_margin(Spacing::Lg.symmetric(Spacing::Sm)),
                )
                .show(ctx, |ui| {
                    ui.horizontal(|ui| {
                        widgets::error(ui, &notice);
                        ui.add_space(Spacing::Md.px());
                        open_logs = ui.small_button("Open log folder").clicked();
                        dismiss = ui.small_button("Dismiss").clicked();
                    });
                });
            if open_logs {
                self.open_log_folder();
            }
            if dismiss || open_logs {
                self.notice = None;
            }
        }
        if let Some(changed) = self.file_watch.changed.clone() {
            let mut reload = false;
            egui::TopBottomPanel::top("file_changed")
                .frame(
                    egui::Frame::new()
                        .fill(theme::panel())
                        .inner_margin(Spacing::Lg.symmetric(Spacing::Sm)),
                )
                .show(ctx, |ui| {
                    // The button comes first: a long path is cut at the right
                    // edge, never the button.
                    ui.horizontal(|ui| {
                        reload = widgets::primary_button(ui, Some(Icon::Refresh), "Reload")
                            .on_hover_text("Open it again, keeping the filter and sort (Ctrl+R)")
                            .clicked();
                        ui.add_space(Spacing::Md.px());
                        let text = format!("{changed}. Reload to see it as it is now.");
                        ui.add(
                            egui::Label::new(egui::RichText::new(&text).color(theme::text()))
                                .truncate(),
                        )
                        .on_hover_text(&text);
                    });
                });
            if reload {
                self.reload_document();
            }
        }
        if let Some(error) = &self.filter_error {
            egui::TopBottomPanel::top("filter_error")
                .frame(
                    egui::Frame::new()
                        .fill(theme::panel())
                        .inner_margin(Spacing::Lg.symmetric(Spacing::Sm)),
                )
                .show(ctx, |ui| {
                    widgets::error(ui, error);
                });
        }
    }

    fn file_menu(&mut self, ui: &mut egui::Ui) {
        let name = self.dataset.as_ref().map(|dataset| {
            parquet_reader::display_path(&dataset.path)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        });
        let label = name.as_deref().map_or_else(
            || "Open".to_owned(),
            |name| {
                if name.chars().count() > FILE_LABEL_CHARS {
                    let short = name.chars().take(FILE_LABEL_CHARS).collect::<String>();
                    format!("{short}…")
                } else {
                    name.to_owned()
                }
            },
        );
        let mut open = None;
        let mut browse = false;
        let mut browse_folder = false;
        let mut browse_import = false;
        let mut new_tab = false;
        let mut refresh = false;
        let mut clear_recent = false;
        let response = widgets::menu(ui, "file", Some(Icon::Folder), &label, false, 420.0, |ui| {
            let path_box = ui.add(
                egui::TextEdit::singleline(&mut self.path_input)
                    .desired_width(f32::INFINITY)
                    .hint_text("A path, or an https, s3, gs or az URL, then Enter"),
            );
            if path_box.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter)) {
                let path = self.path_input.trim();
                if !path.is_empty() {
                    open = Some(PathBuf::from(path));
                }
            }
            ui.add_space(Spacing::Xs.px());
            browse = widgets::menu_item(ui, "Open file…", "Ctrl+O").clicked();
            browse_folder = widgets::menu_item(ui, "Open folder…", "Ctrl+Shift+O")
                .on_hover_text("Every Parquet file in the folder as one table")
                .clicked();
            browse_import = widgets::menu_item(ui, "Open with import options…", "")
                .on_hover_text("A CSV or JSON file with a chosen delimiter, encoding or header")
                .clicked();
            new_tab = widgets::menu_item(ui, "New tab", "Ctrl+T").clicked();
            if let Some(dataset) = &self.dataset {
                refresh = widgets::menu_item(ui, "Reload from disk", "Ctrl+R").clicked();
                if widgets::menu_item(ui, "Copy path", "").clicked() {
                    ui.ctx().copy_text(dataset.path.display().to_string());
                    widgets::close_menu(ui);
                }
            }
            if !self.session.recent_files.is_empty() {
                ui.separator();
                widgets::menu_caption(ui, "Recent");
                for path in &self.session.recent_files {
                    let file = path.file_name().unwrap_or_default().to_string_lossy();
                    let folder = path
                        .parent()
                        .map(|parent| tail(&parent.display().to_string(), FOLDER_HINT_CHARS))
                        .unwrap_or_default();
                    if widgets::menu_item(ui, &file, &folder)
                        .on_hover_text(path.display().to_string())
                        .clicked()
                    {
                        open = Some(path.clone());
                    }
                }
                clear_recent = widgets::menu_item(ui, "Clear recent files", "")
                    .on_hover_text("Forget this list; open tabs stay open")
                    .clicked();
            }
            if open.is_some()
                || browse
                || browse_folder
                || browse_import
                || new_tab
                || refresh
                || clear_recent
            {
                widgets::close_menu(ui);
            }
        });
        if let Some(dataset) = &self.dataset {
            response.on_hover_text(
                parquet_reader::display_path(&dataset.path)
                    .display()
                    .to_string(),
            );
        }
        if browse {
            self.pick_file();
        }
        if browse_folder {
            self.pick_folder();
        }
        if browse_import {
            self.pick_file_with_options();
        }
        if new_tab {
            self.new_tab();
        }
        if refresh {
            self.reload_document();
        }
        if clear_recent {
            self.clear_recent_files();
        }
        if let Some(path) = open {
            self.open_path(path);
        }
    }

    fn filter_box(&mut self, ui: &mut egui::Ui, available: ToolbarAvailability) {
        let filtering = self
            .filtered
            .as_ref()
            .is_some_and(|filtered| filtered.kind == QueryKind::Filter);
        let clearable = filtering || !self.filter_input.is_empty();
        // The text edit reports its inner rect; the margins hold the icon and clear button.
        const LEFT: i8 = 28;
        const RIGHT: i8 = 26;
        let width = ui.available_width().clamp(120.0, 620.0) - f32::from(LEFT + RIGHT);
        let id = egui::Id::new("filter_search");
        // Column names for the word being typed (ADR 0027); Tab takes the first.
        let names = self
            .dataset
            .as_ref()
            .map(|dataset| dataset.column_names.clone())
            .unwrap_or_default();
        let focused = ui.memory(|memory| memory.has_focus(id));
        let suggestions = if focused || self.filter_suggestions_hovered {
            crate::column_filter::filter_suggestions(&self.filter_input, &names)
        } else {
            Vec::new()
        };
        let mut completed = None;
        if focused
            && let Some(first) = suggestions.first()
            && ui.input_mut(|input| input.consume_key(egui::Modifiers::NONE, egui::Key::Tab))
        {
            completed = Some(first.clone());
        }
        let response = ui.add_enabled(
            available.enabled(ToolbarCommand::Filter),
            egui::TextEdit::singleline(&mut self.filter_input)
                .id(id)
                // While column names are offered, Tab takes one instead of
                // moving to the next control.
                .lock_focus(!suggestions.is_empty())
                .desired_width(width)
                .min_size(egui::vec2(width, theme::HEADER_CONTROL_HEIGHT))
                .vertical_align(Align::Center)
                .margin(egui::Margin {
                    left: LEFT,
                    right: RIGHT,
                    top: 0,
                    bottom: 0,
                })
                .hint_text("Filter rows, e.g. amount > 100"),
        );
        let rect = egui::Rect::from_min_max(
            response.rect.min - egui::vec2(f32::from(LEFT), 0.0),
            response.rect.max + egui::vec2(f32::from(RIGHT), 0.0),
        );
        self.filter_suggestions_hovered = false;
        if completed.is_none() && !suggestions.is_empty() {
            let area = egui::Area::new(id.with("suggestions"))
                .order(egui::Order::Foreground)
                .fixed_pos(rect.left_bottom() + egui::vec2(0.0, 4.0))
                .show(ui.ctx(), |ui| {
                    egui::Frame::popup(ui.style()).show(ui, |ui| {
                        ui.set_min_width(220.0);
                        for (index, name) in suggestions.iter().enumerate() {
                            let hint = if index == 0 { "Tab" } else { "" };
                            if widgets::menu_item(ui, name, hint).clicked() {
                                completed = Some(name.clone());
                            }
                        }
                    });
                });
            self.filter_suggestions_hovered = area.response.contains_pointer();
        }
        if let Some(name) = completed {
            self.filter_input = crate::column_filter::complete(&self.filter_input, &name);
            self.filter_suggestions_hovered = false;
            response.request_focus();
            let end = egui::text::CCursor::new(self.filter_input.chars().count());
            if let Some(mut state) = egui::TextEdit::load_state(ui.ctx(), id) {
                state
                    .cursor
                    .set_char_range(Some(egui::text::CCursorRange::one(end)));
                state.store(ui.ctx(), id);
            }
        }
        widgets::icon(
            ui,
            egui::pos2(rect.left() + 15.0, rect.center().y),
            Icon::Search,
            if filtering {
                theme::accent()
            } else {
                theme::muted()
            },
        );
        if filtering {
            ui.painter().rect_stroke(
                rect,
                theme::RADIUS,
                egui::Stroke::new(1.0_f32, theme::accent()),
                egui::StrokeKind::Inside,
            );
        }
        if response.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter)) {
            if self.filter_input.trim().is_empty() {
                self.clear_filter();
            } else {
                self.apply_filter();
            }
        }
        if clearable {
            let clear = egui::Rect::from_center_size(
                egui::pos2(rect.right() - 14.0, rect.center().y),
                egui::vec2(20.0, 20.0),
            );
            let clear_response = ui
                .interact(clear, ui.id().with("clear_filter"), egui::Sense::click())
                .on_hover_text("Clear filter");
            if clear_response.hovered() {
                ui.painter()
                    .rect_filled(clear, theme::RADIUS, theme::hover());
            }
            ui.painter().text(
                clear.center(),
                egui::Align2::CENTER_CENTER,
                "×",
                theme::body(),
                if clear_response.hovered() {
                    theme::text()
                } else {
                    theme::muted()
                },
            );
            if clear_response.clicked() {
                self.clear_filter();
                self.filter_input.clear();
            }
        }
        response.on_hover_text(
            "column == value, !=, >, >=, <, <=, contains, LIKE a%\n\
             column IN (a, b), BETWEEN a AND b, IS NULL; NOT IN / NOT LIKE / IS NOT NULL\n\
             * contains text: any column holds the text\n\
             Join tests with AND and OR; group them with brackets\n\
             Enter applies the filter (Ctrl+F)",
        );
    }

    /// Sort, Columns and Steps in one popup, one page at a time.
    fn view_menu(&mut self, ui: &mut egui::Ui, label: &str) {
        let keys = self.sort_keys();
        let sorted = (!keys.is_empty()).then(|| self.describe_sort(keys));
        let hint = sorted.as_ref().map_or_else(
            || "Sort, columns, undo and saved views".to_owned(),
            |sorted| format!("Sorted by {sorted}"),
        );
        let page_id = egui::Id::new(VIEW_MENU_PAGE);
        let mut page = ui
            .data(|data| data.get_temp::<ViewPage>(page_id))
            .unwrap_or_default();
        widgets::menu(
            ui,
            "view",
            Some(Icon::Columns),
            label,
            sorted.is_some(),
            super::steps::STEPS_MENU_WIDTH,
            |ui| {
                if let Some(choice) = widgets::segmented(
                    ui,
                    page,
                    &[
                        (ViewPage::Sort, "Sort", true),
                        (ViewPage::Columns, "Columns", true),
                        (ViewPage::Steps, "Steps", true),
                    ],
                ) {
                    page = choice;
                    ui.data_mut(|data| data.insert_temp(page_id, page));
                }
                ui.separator();
                match page {
                    ViewPage::Sort => self.sort_page(ui),
                    ViewPage::Columns => self.columns_menu(ui),
                    ViewPage::Steps => self.steps_menu(ui),
                }
            },
        )
        .on_hover_text(hint);
    }

    /// Opens the View menu at `page`: a chip's click.
    pub(in crate::app) fn open_view_menu(&mut self, ctx: &egui::Context, page: ViewPage) {
        ctx.data_mut(|data| data.insert_temp(egui::Id::new(VIEW_MENU_PAGE), page));
        ctx.memory_mut(|memory| memory.open_popup(egui::Id::new(("menu", "view"))));
    }

    fn sort_page(&mut self, ui: &mut egui::Ui) {
        let names = self
            .dataset
            .as_ref()
            .map(|dataset| dataset.column_names.clone())
            .unwrap_or_default();
        let sorted = !self.sort_keys().is_empty();
        let mut toggle = None;
        let mut clear = false;
        // A SQL result is in the order its query gives; only running it again undoes a sort.
        let sql_result = self
            .filtered
            .as_ref()
            .is_some_and(|filtered| filtered.kind == QueryKind::Sql);
        if sorted {
            if sql_result {
                widgets::menu_caption(ui, "Run the query again for its own order.");
            } else {
                clear = widgets::menu_item(ui, "Back to file order", "").clicked();
            }
            ui.separator();
        }
        egui::ScrollArea::vertical()
            .id_salt("sort_columns")
            .max_height(320.0)
            .show(ui, |ui| {
                for (column, name) in names.iter().enumerate().take(MENU_COLUMNS) {
                    if widgets::menu_item(ui, &self.sort_heading(column, name), "").clicked() {
                        toggle = Some(column);
                    }
                }
            });
        if names.len() > MENU_COLUMNS {
            widgets::menu_caption(
                ui,
                &format!(
                    "First {MENU_COLUMNS} columns. Right-click a grid header to sort any column."
                ),
            );
        }
        if clear || toggle.is_some() {
            widgets::close_menu(ui);
        }
        if clear {
            self.clear_sort();
        }
        if let Some(column) = toggle {
            self.toggle_sort(column);
        }
    }

    /// Tools that make something new from the data: a summary, a chart, a
    /// calculated column, a profile or a comparison.
    fn analyze_menu(&mut self, ui: &mut egui::Ui, available: ToolbarAvailability, label: &str) {
        let mut summarize = false;
        let mut formula = false;
        let mut chart = false;
        let mut profile = false;
        let mut compare = false;
        let tabs = self.tab_count();
        ui.add_enabled_ui(available.enabled(ToolbarCommand::Charts), |ui| {
            widgets::menu(
                ui,
                "analyze",
                Some(Icon::Chart),
                label,
                false,
                300.0,
                |ui| {
                    summarize = widgets::menu_item(ui, "Summarize…", "")
                        .on_hover_text("Rows by a column, with counts, totals or averages")
                        .clicked();
                    chart = widgets::menu_item(ui, "Chart…", "")
                        .on_hover_text("A bar or line chart of the file, a query or this result")
                        .clicked();
                    formula = widgets::menu_item(ui, "Add a column…", "")
                        .on_hover_text("A column with a formula, such as price * qty")
                        .clicked();
                    ui.separator();
                    profile = widgets::menu_item(ui, "Profile all columns", "")
                    .on_hover_text(
                        "Nulls, distinct values, min, max and mean of every column, in one scan",
                    )
                    .clicked();
                    if tabs > 1 {
                        compare = widgets::menu_item(ui, "Compare with another tab…", "")
                            .on_hover_text("Columns and rows of this tab against another one")
                            .clicked();
                    }
                    if summarize || chart || formula || profile || compare {
                        widgets::close_menu(ui);
                    }
                },
            )
            .on_hover_text("Summarize, chart, add a column, profile or compare");
        });
        if summarize {
            self.open_summarize(None);
        }
        if chart {
            self.chart.visible = true;
            self.persist_session();
        }
        if formula {
            self.open_formula(None);
        }
        if profile {
            self.run_file_profile();
        }
        if compare {
            self.open_compare();
        }
    }

    fn columns_menu(&mut self, ui: &mut egui::Ui) {
        let entries = self.dataset.as_ref().map_or_else(Vec::new, |dataset| {
            let search = self.column_search.to_lowercase();
            dataset
                .column_names
                .iter()
                .enumerate()
                .filter(|(_, name)| search.is_empty() || name.to_lowercase().contains(&search))
                .take(MENU_COLUMNS)
                .map(|(source, name)| (source, name.clone()))
                .collect::<Vec<_>>()
        });
        let mut toggle = None;
        let mut move_column = None;
        let mut resize = None;
        let mut fit = None;
        let mut reset = false;
        let mut unpin = false;
        ui.horizontal(|ui| {
            widgets::switch(ui, &mut self.show_column_types, "Show types");
            ui.add_space(Spacing::Md.px());
            widgets::switch(ui, &mut self.freeze_header, "Pin header");
            let pinned = self.column_layout.pinned();
            if pinned > 0 {
                ui.add_space(Spacing::Md.px());
                unpin = ui
                    .small_button(format!(
                        "Unpin {pinned} column{}",
                        if pinned == 1 { "" } else { "s" }
                    ))
                    .on_hover_text("Pin columns from a header's right-click menu")
                    .clicked();
            }
        });
        if unpin {
            self.header_action = Some(HeaderAction::Pin(0));
        }
        ui.separator();
        ui.horizontal(|ui| {
            if ui
                .button("Reset")
                .on_hover_text("Show every column in file order")
                .clicked()
            {
                reset = true;
            }
            ui.add(
                egui::TextEdit::singleline(&mut self.column_search)
                    .desired_width(f32::INFINITY)
                    .hint_text("Find a column"),
            );
        });
        if entries.is_empty() {
            widgets::menu_caption(ui, "No column matches.");
        }
        egui::ScrollArea::vertical()
            .id_salt("column_layout")
            .max_height(320.0)
            .show(ui, |ui| {
                for (source, name) in &entries {
                    ui.horizontal(|ui| {
                        let mut shown = !self.column_layout.is_hidden(*source);
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if ui
                                .small_button("Fit")
                                .on_hover_text("Fit width to loaded values")
                                .clicked()
                            {
                                fit = Some(*source);
                            }
                            let mut width = self.column_layout.width(*source, INITIAL_COLUMN_WIDTH);
                            if ui
                                .add(
                                    egui::DragValue::new(&mut width)
                                        .range(MIN_COLUMN_WIDTH..=MAX_COLUMN_WIDTH)
                                        .speed(2.0)
                                        .suffix(" px"),
                                )
                                .on_hover_text("Column width")
                                .changed()
                            {
                                resize = Some((*source, width));
                            }
                            for (glyph, direction, hint) in [
                                (Icon::ArrowDown, 1, "Move later"),
                                (Icon::ArrowUp, -1, "Move earlier"),
                            ] {
                                if widgets::tool_button(ui, Some(glyph), "", false)
                                    .on_hover_text(hint)
                                    .clicked()
                                {
                                    move_column = Some((*source, direction));
                                }
                            }
                            ui.with_layout(Layout::left_to_right(Align::Center), |ui| {
                                if ui
                                    .add(egui::Checkbox::new(&mut shown, egui::RichText::new(name)))
                                    .changed()
                                {
                                    toggle = Some((*source, shown));
                                }
                            });
                        });
                    });
                }
            });
        if entries.len() == MENU_COLUMNS {
            widgets::menu_caption(
                ui,
                &format!("First {MENU_COLUMNS} matches. Narrow the search."),
            );
        }
        if let Some((source, shown)) = toggle {
            self.column_layout.set_hidden(source, !shown);
            self.apply_column_layout_change();
        }
        if let Some((source, direction)) = move_column
            && self.column_layout.move_source(source, direction)
        {
            self.apply_column_layout_change();
        }
        if let Some((source, width)) = resize {
            self.column_layout.set_width(source, width);
            self.save_column_layout();
        }
        if let Some(source) = fit {
            self.auto_fit_column(source);
        }
        if reset {
            self.reset_column_layout();
        }
    }

    fn export_menu(&mut self, ui: &mut egui::Ui) {
        let has_row = self.selected_batch_row().is_some();
        for (caption, selected) in [("Result", false), ("Selected row", true)] {
            if selected {
                ui.separator();
            }
            widgets::menu_caption(ui, caption);
            for format in ExportFormat::ALL {
                let label = format!("{}…", format.label());
                let hint = format!(".{}", format.extension());
                if ui
                    .add_enabled_ui(!selected || has_row, |ui| {
                        widgets::menu_item(ui, &label, &hint)
                    })
                    .inner
                    .clicked()
                {
                    self.start_export(format, selected);
                    widgets::close_menu(ui);
                }
            }
        }
        ui.separator();
        for (label, hint, row) in [("Copy cell", "Ctrl+C", false), ("Copy row", "", true)] {
            if ui
                .add_enabled_ui(has_row, |ui| widgets::menu_item(ui, label, hint))
                .inner
                .clicked()
            {
                self.copy_selection(ui.ctx(), row);
                widgets::close_menu(ui);
            }
        }
        if self.export.is_running() {
            ui.separator();
            if widgets::menu_item(ui, "Cancel export", "").clicked() {
                self.cancel_export();
                widgets::close_menu(ui);
            }
        }
    }

    fn inspector_toggle(&mut self, ui: &mut egui::Ui, available: ToolbarAvailability) {
        if ui
            .add_enabled_ui(available.enabled(ToolbarCommand::Inspector), |ui| {
                widgets::tool_button(ui, Some(Icon::Panel), "", self.show_inspector)
            })
            .inner
            .on_hover_text("Inspector (Ctrl+I)")
            .clicked()
        {
            self.show_inspector = !self.show_inspector;
            self.persist_session();
        }
    }

    /// The app's own settings and help, apart from any file.
    fn main_menu(&mut self, ui: &mut egui::Ui) {
        let mut theme_choice = None;
        let mut accent_choice = None;
        let mut preset_choice = None;
        let mut zoom = None;
        let mut shortcuts = false;
        let mut open_logs = false;
        widgets::icon_menu(ui, "main", Icon::Menu, 420.0, |ui| {
            widgets::menu_caption(ui, "Appearance");
            ui.horizontal(|ui| {
                ui.add_space(Spacing::Md.px());
                ui.label(RichText::new("Theme").color(theme::muted()));
                ui.add_space(Spacing::Sm.px());
                if let Some(choice) = widgets::segmented(
                    ui,
                    self.session.preferences.theme,
                    &[
                        (ThemeChoice::Dark, "Dark", true),
                        (ThemeChoice::Light, "Light", true),
                        (ThemeChoice::System, "System", true),
                    ],
                ) {
                    theme_choice = Some(choice);
                }
            });
            ui.horizontal(|ui| {
                ui.add_space(Spacing::Md.px());
                ui.label(RichText::new("Style").color(theme::muted()));
                ui.add_space(Spacing::Sm.px());
                let presets =
                    crate::session::Preset::ALL.map(|preset| (preset, preset.label(), true));
                if let Some(preset) =
                    widgets::segmented(ui, self.session.preferences.preset, &presets)
                {
                    preset_choice = Some(preset);
                }
            });
            ui.horizontal(|ui| {
                ui.add_space(Spacing::Md.px());
                ui.label(RichText::new("Accent").color(theme::muted()));
                ui.add_space(Spacing::Sm.px());
                ui.spacing_mut().item_spacing.x = Spacing::Xs.px();
                let current = self.session.preferences.accent;
                for accent in Accent::ALL {
                    if widgets::accent_swatch(
                        ui,
                        theme::accent_swatch(accent),
                        accent == current,
                        accent.label(),
                    )
                    .clicked()
                    {
                        accent_choice = Some(accent);
                    }
                }
            });
            ui.horizontal(|ui| {
                ui.add_space(Spacing::Md.px());
                ui.label(RichText::new("Zoom").color(theme::muted()));
                ui.add_space(Spacing::Sm.px());
                let current = ui.ctx().zoom_factor();
                if ui
                    .small_button("−")
                    .on_hover_text("Zoom out (Ctrl+-)")
                    .clicked()
                {
                    zoom = Some(current - 0.1);
                }
                if ui
                    .small_button(format!("{}%", (current * 100.0).round()))
                    .on_hover_text("Normal size (Ctrl+0)")
                    .clicked()
                {
                    zoom = Some(1.0);
                }
                if ui
                    .small_button("+")
                    .on_hover_text("Zoom in (Ctrl+=)")
                    .clicked()
                {
                    zoom = Some(current + 0.1);
                }
            });
            ui.separator();
            shortcuts = widgets::menu_item(ui, "Keyboard shortcuts", "F1").clicked();
            open_logs = widgets::menu_item(ui, "Open log folder", "")
                .on_hover_text("The log and any crash reports, to send with a bug report")
                .clicked();
            if shortcuts || open_logs {
                widgets::close_menu(ui);
            }
        })
        .on_hover_text("Appearance, keyboard shortcuts and the log folder");
        if let Some(accent) = accent_choice {
            self.set_accent(accent);
        }
        if let Some(preset) = preset_choice {
            self.set_preset(preset);
        }
        if let Some(choice) = theme_choice {
            self.set_theme_choice(choice);
        }
        if let Some(zoom) = zoom {
            self.set_zoom(ui.ctx(), zoom);
        }
        if shortcuts {
            self.show_shortcuts = true;
        }
        if open_logs {
            self.open_log_folder();
        }
    }

    /// Close, maximize and minimize, laid out right to left.
    fn window_controls(&mut self, ui: &mut egui::Ui) {
        let ctx = ui.ctx().clone();
        ui.spacing_mut().item_spacing.x = 0.0;
        if widgets::window_button(ui, Icon::Close, "Close", true).clicked() {
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
        if widgets::window_button(ui, Icon::Maximize, "Maximize or restore", false).clicked() {
            toggle_maximized(&ctx);
        }
        if widgets::window_button(ui, Icon::Minimize, "Minimize", false).clicked() {
            ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(true));
        }
        ui.spacing_mut().item_spacing.x = Spacing::Xs.px();
    }

    pub(in crate::app) fn pick_file(&mut self) {
        if let Some(path) = rfd::FileDialog::new()
            .add_filter("Data files", parquet_reader::FileFormat::EXTENSIONS)
            .add_filter("Parquet", &["parquet"])
            .add_filter("CSV", &["csv", "tsv"])
            .add_filter("JSON", &["json", "jsonl", "ndjson"])
            .add_filter("Arrow / Feather", &["arrow", "feather", "ipc", "arrows"])
            .add_filter(
                "Excel / OpenDocument",
                &["xlsx", "xlsm", "xlsb", "xls", "ods"],
            )
            .pick_file()
        {
            self.open_path(path);
        }
    }

    /// Opens every Parquet file in a chosen folder as one table.
    pub(in crate::app) fn pick_folder(&mut self) {
        if let Some(path) = rfd::FileDialog::new().pick_folder() {
            self.open_path(path);
        }
    }

    pub(in crate::app) fn jump_to_input(&mut self) {
        match self.jump_row_input.trim().parse::<u64>() {
            Ok(one_based) if one_based > 0 => {
                let row = one_based - 1;
                if let Some(filtered) = &self.filtered {
                    if let Some(total) = filtered.total()
                        && row >= total
                    {
                        self.status = format!("The result has {} rows", theme::number(total));
                        return;
                    }
                    // Anywhere in the result: read on to it, or start nearer (ADR 0012).
                    self.jump_to_result(row);
                    return;
                } else if row < self.grid.rows {
                    self.grid.jump_to_row(row);
                } else {
                    self.status = format!("The file has {} rows", theme::number(self.grid.rows));
                    return;
                }
                self.jump_target = Some(row);
                if self.filtered.is_none()
                    && let Some(page) = self.grid.page_for_row(row)
                {
                    self.request_page(page);
                }
                self.status = format!("Jumped to row {one_based}");
            }
            _ => {
                let rows = self
                    .filtered
                    .as_ref()
                    .map_or(Some(self.grid.rows), |filtered| filtered.total());
                self.status = match rows {
                    Some(rows) if rows > 0 => {
                        format!("Enter a row number from 1 to {}", theme::number(rows))
                    }
                    _ => "Enter a row number, from 1".to_string(),
                };
            }
        }
    }
}

/// The last `max_chars` characters of `text`, with "…" in front when it was cut.
/// The end of a folder path tells recent files apart; the start rarely does.
fn tail(text: &str, max_chars: usize) -> String {
    let count = text.chars().count();
    if count <= max_chars {
        return text.to_owned();
    }
    let kept = text.chars().skip(count - max_chars).collect::<String>();
    format!("…{kept}")
}

/// Strips along the window edges and corners that resize the window. PAVI draws
/// its own title bar, so the window has no border of its own to drag (except
/// on macOS, which keeps the system's; see `native_window_frame`).
/// A 1 px line around the window where PAVI draws its own frame, as GNOME's
/// windows have: drawn above everything else, left out when the window is
/// maximized or full screen and on macOS, where the system frame stays.
pub(in crate::app) fn window_edge(ctx: &egui::Context) {
    if native_window_frame() {
        return;
    }
    let (maximized, fullscreen) = ctx.input(|input| {
        let viewport = input.viewport();
        (
            viewport.maximized.unwrap_or(false),
            viewport.fullscreen.unwrap_or(false),
        )
    });
    if maximized || fullscreen {
        return;
    }
    ctx.layer_painter(egui::LayerId::new(
        egui::Order::Foreground,
        egui::Id::new("window_edge"),
    ))
    .rect_stroke(
        ctx.screen_rect(),
        0.0,
        egui::Stroke::new(1.0_f32, theme::window_edge()),
        egui::StrokeKind::Inside,
    );
}

pub(in crate::app) fn window_resize_handles(ctx: &egui::Context) {
    use egui::{CursorIcon, ResizeDirection};
    if native_window_frame() {
        return;
    }
    let (maximized, fullscreen) = ctx.input(|input| {
        let viewport = input.viewport();
        (
            viewport.maximized.unwrap_or(false),
            viewport.fullscreen.unwrap_or(false),
        )
    });
    if maximized || fullscreen {
        return;
    }
    let screen = ctx.screen_rect();
    let edge = theme::RESIZE_BORDER;
    let corner = edge * 3.0;
    let (left, right, top, bottom) = (screen.left(), screen.right(), screen.top(), screen.bottom());
    let strip = |x: std::ops::RangeInclusive<f32>, y: std::ops::RangeInclusive<f32>| {
        egui::Rect::from_x_y_ranges(x, y)
    };
    let handles = [
        (
            ResizeDirection::North,
            CursorIcon::ResizeNorth,
            strip(left + corner..=right - corner, top..=top + edge),
        ),
        (
            ResizeDirection::South,
            CursorIcon::ResizeSouth,
            strip(left + corner..=right - corner, bottom - edge..=bottom),
        ),
        (
            ResizeDirection::West,
            CursorIcon::ResizeWest,
            strip(left..=left + edge, top + corner..=bottom - corner),
        ),
        (
            ResizeDirection::East,
            CursorIcon::ResizeEast,
            strip(right - edge..=right, top + corner..=bottom - corner),
        ),
        (
            ResizeDirection::NorthWest,
            CursorIcon::ResizeNorthWest,
            strip(left..=left + corner, top..=top + edge),
        ),
        (
            ResizeDirection::NorthEast,
            CursorIcon::ResizeNorthEast,
            strip(right - corner..=right, top..=top + edge),
        ),
        (
            ResizeDirection::SouthWest,
            CursorIcon::ResizeSouthWest,
            strip(left..=left + corner, bottom - edge..=bottom),
        ),
        (
            ResizeDirection::SouthEast,
            CursorIcon::ResizeSouthEast,
            strip(right - corner..=right, bottom - edge..=bottom),
        ),
    ];
    for (direction, cursor, rect) in handles {
        egui::Area::new(egui::Id::new(("window_resize", format!("{direction:?}"))))
            .order(egui::Order::Foreground)
            .fixed_pos(rect.min)
            .movable(false)
            .constrain(false)
            .show(ctx, |ui| {
                let (_, response) = ui.allocate_exact_size(rect.size(), egui::Sense::drag());
                if response.hovered() || response.dragged() {
                    ctx.set_cursor_icon(cursor);
                }
                if response.drag_started() {
                    ctx.send_viewport_cmd(egui::ViewportCommand::BeginResize(direction));
                }
            });
    }
}

fn toggle_maximized(ctx: &egui::Context) {
    ctx.send_viewport_cmd(egui::ViewportCommand::Maximized(
        !ctx.input(|i| i.viewport().maximized.unwrap_or(false)),
    ));
}
