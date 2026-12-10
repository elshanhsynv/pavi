//! The Preferences dialog: how PAVI looks, apart from any file. Opened from
//! the main menu or with Ctrl+, and saved in the session as each is chosen.

use super::super::*;
use super::{charts::field, spacing::Spacing, theme, widgets};

/// Width of the dialog.
const DIALOG_WIDTH: f32 = 440.0;

impl PaviApp {
    pub(in crate::app) fn show_preferences_window(&mut self, ctx: &egui::Context) {
        if !self.show_preferences {
            return;
        }
        if ctx.input_mut(|input| input.consume_key(egui::Modifiers::NONE, egui::Key::Escape)) {
            self.show_preferences = false;
            return;
        }
        let mut open = true;
        let mut theme_choice = None;
        let mut preset_choice = None;
        let mut accent_choice = None;
        let mut zoom = None;
        let preferences = self.session.preferences.clone();
        egui::Window::new("Preferences")
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, egui::Vec2::ZERO)
            .show(ctx, |ui| {
                ui.set_width(DIALOG_WIDTH);
                ui.spacing_mut().item_spacing = Spacing::Md.vec(Spacing::Sm);
                heading(ui, "Appearance");
                widgets::card(ui, |ui| {
                    field(ui, "Theme", |ui| {
                        theme_choice = widgets::segmented(
                            ui,
                            preferences.theme,
                            &[
                                (ThemeChoice::Dark, "Dark", true),
                                (ThemeChoice::Light, "Light", true),
                                (ThemeChoice::System, "System", true),
                            ],
                        );
                    });
                    field(ui, "Style", |ui| {
                        let presets = crate::session::Preset::ALL
                            .map(|preset| (preset, preset.label(), true));
                        preset_choice = widgets::segmented(ui, preferences.preset, &presets);
                    });
                    field(ui, "Accent", |ui| {
                        ui.spacing_mut().item_spacing.x = Spacing::Xs.px();
                        for accent in Accent::ALL {
                            if widgets::accent_swatch(
                                ui,
                                theme::accent_swatch(accent),
                                accent == preferences.accent,
                                accent.label(),
                            )
                            .clicked()
                            {
                                accent_choice = Some(accent);
                            }
                        }
                    });
                });
                heading(ui, "Size");
                widgets::card(ui, |ui| {
                    field(ui, "Zoom", |ui| {
                        let current = ui.ctx().zoom_factor();
                        if widgets::tool_button(ui, None, "−", false)
                            .on_hover_text("Smaller (Ctrl+-)")
                            .clicked()
                        {
                            zoom = Some(current - 0.1);
                        }
                        ui.label(
                            RichText::new(format!("{}%", (current * 100.0).round()))
                                .color(theme::text()),
                        );
                        if widgets::tool_button(ui, None, "+", false)
                            .on_hover_text("Larger (Ctrl+=)")
                            .clicked()
                        {
                            zoom = Some(current + 0.1);
                        }
                        if (current - 1.0).abs() > f32::EPSILON
                            && widgets::tool_button(ui, None, "Reset", false)
                                .on_hover_text("Normal size (Ctrl+0)")
                                .clicked()
                        {
                            zoom = Some(1.0);
                        }
                    });
                });
                ui.label(
                    RichText::new("Changes apply at once and are kept for next time.")
                        .font(theme::small())
                        .color(theme::muted()),
                );
            });
        if !open {
            self.show_preferences = false;
        }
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
            self.set_zoom(ctx, zoom);
        }
    }
}

/// A group's title above its card, as GNOME's preference pages have.
fn heading(ui: &mut egui::Ui, text: &str) {
    ui.label(RichText::new(text).font(theme::body()).strong());
}
