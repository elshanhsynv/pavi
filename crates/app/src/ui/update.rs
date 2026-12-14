//! The "Check for updates" dialog (ADR 0037).

use super::super::*;
use super::{spacing::Spacing, theme, widgets};
use crate::update::UpdateState;

impl PaviApp {
    pub(in crate::app) fn show_update_window(&mut self, ctx: &egui::Context) {
        if !self.updates.open {
            return;
        }
        let mut open = true;
        let mut check = false;
        let mut install = None;
        let mut quit = false;
        widgets::dialog(ctx, "Updates", &mut open).show(ctx, |ui| {
            ui.set_width(theme::DIALOG_WIDTH);
            ui.spacing_mut().item_spacing = Spacing::Md.vec(Spacing::Sm);
            let current = env!("CARGO_PKG_VERSION");
            match &self.updates.state {
                UpdateState::Idle => {
                    ui.label(format!("This is PAVI {current}."));
                    check = ui.button("Check for updates").clicked();
                }
                UpdateState::Checking(_) => {
                    ui.horizontal(|ui| {
                        widgets::spinner(ui, None);
                        ui.label("Asking GitHub for the latest release…");
                    });
                }
                UpdateState::UpToDate => {
                    ui.label(format!("PAVI {current} is up to date."));
                    check = ui.button("Check again").clicked();
                }
                UpdateState::Available(version) => {
                    ui.label(format!("PAVI {version} is available. This is {current}."));
                    ui.label("Updating replaces the programs in PAVI's folder.");
                    ui.horizontal(|ui| {
                        if widgets::primary_button(ui, None, "Update").clicked() {
                            install = Some(*version);
                        }
                        ui.hyperlink_to("Release notes", pavi_update::release_page(*version));
                    });
                }
                UpdateState::Installing {
                    version, progress, ..
                } => {
                    let share = progress.share();
                    ui.label(format!("Downloading PAVI {version}…"));
                    match share {
                        Some(share) => {
                            ui.add(egui::ProgressBar::new(share).show_percentage());
                        }
                        None => {
                            widgets::spinner(ui, None);
                        }
                    }
                    if ui.button("Cancel").clicked() {
                        progress.cancel();
                    }
                }
                UpdateState::Installed(version) => {
                    ui.label(format!(
                        "PAVI {version} is installed. Close PAVI and open it again to use it."
                    ));
                    quit = ui.button("Close PAVI").clicked();
                }
                UpdateState::Failed(error) => {
                    widgets::error(ui, error);
                    ui.horizontal(|ui| {
                        check = ui.button("Try again").clicked();
                        ui.hyperlink_to("Download by hand", pavi_update::releases_page());
                    });
                }
            }
        });
        self.updates.open = open;
        if check {
            self.updates.check();
        }
        if let Some(version) = install {
            self.updates.install(version);
        }
        if quit {
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
    }
}
