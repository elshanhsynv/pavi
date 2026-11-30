use super::super::{tabs::TabLabel, *};
use super::{
    spacing::Spacing,
    theme,
    widgets::{self, Icon},
};

/// Widest a tab gets; longer names are cut with "…".
const TAB_MAX_WIDTH: f32 = 220.0;
const TAB_MIN_WIDTH: f32 = 96.0;
/// Side of a tab's close button.
const CLOSE_SIZE: f32 = 18.0;
/// Room for a tab's icon, before its name.
const TAB_ICON_SPACE: f32 = 22.0;

/// What the user did in the tab strip this frame.
enum TabAction {
    Show(usize),
    Close(usize),
    New,
    /// Move a dragged tab to another position.
    Move(usize, usize),
}

impl PaviApp {
    /// One tab per open file or folder, under the top bar. Shown once a second
    /// tab is open; with one tab the top bar's file button names it.
    pub(in crate::app) fn show_tab_strip(&mut self, ctx: &egui::Context) {
        if self.tab_count() < 2 {
            return;
        }
        let labels = self.tab_labels();
        // Once per newly opened tab, so the strip can still be scrolled by hand.
        let reveal = self.tabs.revealed != Some(self.tab_id);
        self.tabs.revealed = Some(self.tab_id);
        let mut action = None;
        egui::TopBottomPanel::top("tab_strip")
            .exact_height(theme::TAB_BAR_HEIGHT)
            .frame(
                egui::Frame::new()
                    .fill(theme::panel())
                    .inner_margin(egui::Margin {
                        left: Spacing::Md as i8,
                        ..egui::Margin::ZERO
                    }),
            )
            .show_separator_line(false)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 1.0;
                    egui::ScrollArea::horizontal()
                        .id_salt("tab_strip_scroll")
                        .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysHidden)
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                let mut rects = Vec::with_capacity(labels.len());
                                let mut dragged = None;
                                for (index, label) in labels.iter().enumerate() {
                                    let (rect, chosen, dragging) = tab(ui, index, label);
                                    if reveal && label.active {
                                        // Ctrl+Tab or a new tab can land past the edge.
                                        ui.scroll_to_rect(rect, None);
                                    }
                                    rects.push(rect);
                                    if dragging {
                                        dragged = Some(index);
                                    }
                                    if let Some(chosen) = chosen {
                                        action = Some(chosen);
                                    }
                                }
                                // A dragged tab takes the place of the tab under the pointer.
                                if let (Some(from), Some(pointer)) =
                                    (dragged, ui.ctx().pointer_interact_pos())
                                    && let Some(to) = rects
                                        .iter()
                                        .position(|rect| rect.x_range().contains(pointer.x))
                                    && to != from
                                {
                                    action = Some(TabAction::Move(from, to));
                                }
                                ui.add_space(Spacing::Xs.px());
                                if widgets::tool_button(ui, Some(Icon::Plus), "", false)
                                    .on_hover_text("New tab (Ctrl+T)")
                                    .clicked()
                                {
                                    action = Some(TabAction::New);
                                }
                            });
                        });
                });
            });
        match action {
            Some(TabAction::Show(index)) => self.switch_tab(index),
            Some(TabAction::Close(index)) => self.close_tab(index),
            Some(TabAction::New) => {
                self.new_tab();
            }
            Some(TabAction::Move(from, to)) => self.move_tab(from, to),
            None => {}
        }
    }
}

/// Draws one tab: click shows it, middle-click or × closes it, dragging moves
/// it. Returns its rectangle, what was chosen, and whether it is being dragged.
fn tab(ui: &mut egui::Ui, index: usize, label: &TabLabel) -> (egui::Rect, Option<TabAction>, bool) {
    let height = theme::TAB_BAR_HEIGHT;
    let icon_space = TAB_ICON_SPACE;
    let text_color = if label.active {
        theme::text()
    } else {
        theme::muted()
    };
    let galley = widgets::elided(
        ui,
        &label.title,
        theme::body(),
        text_color,
        TAB_MAX_WIDTH - icon_space - CLOSE_SIZE - 3.0 * Spacing::Sm.px(),
    );
    let width = (icon_space + galley.size().x + CLOSE_SIZE + 3.0 * Spacing::Sm.px())
        .clamp(TAB_MIN_WIDTH, TAB_MAX_WIDTH);
    let (rect, _) = ui.allocate_exact_size(egui::vec2(width, height), egui::Sense::hover());
    // Keyed by the tab, not its position, so a tab being dragged stays the one
    // dragged after it moves.
    let response = ui.interact(
        rect,
        egui::Id::new(("tab", label.id)),
        egui::Sense::click_and_drag(),
    );
    response.widget_info(|| {
        egui::WidgetInfo::selected(
            egui::WidgetType::SelectableLabel,
            ui.is_enabled(),
            label.active,
            &label.title,
        )
    });
    let hovered = response.hovered();
    let painter = ui.painter();
    let fill = if label.active {
        theme::background()
    } else if hovered {
        theme::hover()
    } else {
        theme::panel()
    };
    painter.rect_filled(
        rect,
        egui::CornerRadius {
            nw: theme::RADIUS,
            ne: theme::RADIUS,
            sw: 0,
            se: 0,
        },
        fill,
    );
    if label.active {
        painter.line_segment(
            [rect.left_top(), rect.right_top()],
            egui::Stroke::new(2.0_f32, theme::accent()),
        );
    }
    let left = rect.left() + Spacing::Sm.px();
    widgets::icon(
        ui,
        egui::pos2(left + 7.0, rect.center().y),
        if label.folder {
            Icon::Folder
        } else {
            Icon::Columns
        },
        if label.active {
            theme::accent()
        } else {
            theme::muted()
        },
    );
    painter.galley(
        egui::pos2(left + icon_space, rect.center().y - galley.size().y / 2.0),
        galley,
        text_color,
    );

    // The close button shows on the open tab and on the one under the pointer.
    let close_rect = egui::Rect::from_center_size(
        egui::pos2(
            rect.right() - Spacing::Sm.px() - CLOSE_SIZE / 2.0,
            rect.center().y,
        ),
        egui::vec2(CLOSE_SIZE, CLOSE_SIZE),
    );
    let close = ui
        .interact(
            close_rect,
            ui.id().with(("close_tab", index)),
            egui::Sense::click(),
        )
        .on_hover_text("Close tab (Ctrl+W)");
    if label.active || hovered || close.hovered() {
        if close.hovered() {
            ui.painter()
                .rect_filled(close_rect, theme::RADIUS, theme::hover());
        }
        widgets::icon(ui, close_rect.center(), Icon::Close, theme::muted());
    }
    let dragging = response.dragged();
    if dragging {
        ui.ctx().set_cursor_icon(egui::CursorIcon::Grabbing);
    }
    if close.clicked() || response.middle_clicked() {
        return (rect, Some(TabAction::Close(index)), dragging);
    }
    let response = match &label.path {
        Some(path) => response.on_hover_text(format!("{}\nDrag to move", path.display())),
        None => response,
    };
    // Pressing a tab shows it, so the tab being dragged is the one on screen.
    let show = response.clicked() || response.drag_started();
    (rect, show.then_some(TabAction::Show(index)), dragging)
}
