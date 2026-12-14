// Release builds are GUI-only on Windows: no console window next to the app.
// Debug builds keep the console for diagnostics.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod analysis;
mod app;
mod cast;
mod chart;
mod column_filter;
mod compare;
mod copy;
mod export;
mod find;
mod formula;
mod import;
mod inspector;
mod logging;
mod pages;
mod profile;
mod results;
mod session;
mod sql_editor;
mod state;
mod summarize;
mod update;
mod view;

use eframe::{egui, wgpu};
use std::path::PathBuf;

fn main() -> eframe::Result {
    let initial_path = std::env::args_os().nth(1).map(PathBuf::from);
    // Without a writable folder the app still runs, without a log.
    if logging::init(&logging::log_dir()).is_ok() {
        log::info!(
            "PAVI {} started on {} {}",
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH
        );
    }
    // Temporary folders a stopped PAVI left behind (a sort's spill files can
    // be many GB) are removed in the background; folders in use are locked.
    let _ = std::thread::Builder::new()
        .name("pavi-cleanup".into())
        .spawn(|| {
            parquet_reader::remove_leftover_temp_folders();
            // Programs an earlier update moved aside (ADR 0037).
            pavi_update::remove_old_programs();
        });
    // wgpu (ADR 0033), on one graphics API at a time (`app::wgpu_backends`).
    // OpenGL through glow when none can start, as on old drivers, some
    // virtual machines and remote desktops. eframe keeps its event loop, so
    // each try opens its window in the same process.
    for backends in app::wgpu_backends() {
        match run(eframe::Renderer::Wgpu, backends, initial_path.clone()) {
            Err(eframe::Error::Wgpu(error)) => {
                log::warn!("wgpu on {backends:?} could not draw the window: {error}");
            }
            result => return result,
        }
    }
    log::warn!("drawing the window with OpenGL");
    run(
        eframe::Renderer::Glow,
        wgpu::Backends::empty(),
        initial_path,
    )
}

/// Opens PAVI's window drawn by `renderer` (wgpu on `backends`) and runs it
/// until it closes.
fn run(
    renderer: eframe::Renderer,
    backends: wgpu::Backends,
    initial_path: Option<PathBuf>,
) -> eframe::Result {
    eframe::run_native(
        "PAVI",
        native_options(renderer, backends),
        Box::new(move |creation| {
            app::apply_theme(&creation.egui_ctx);
            Ok(Box::new(app::PaviApp::new(initial_path)))
        }),
    )
}

fn native_options(renderer: eframe::Renderer, backends: wgpu::Backends) -> eframe::NativeOptions {
    let mut wgpu_options = eframe::egui_wgpu::WgpuConfiguration::default();
    if let eframe::egui_wgpu::WgpuSetup::CreateNew(setup) = &mut wgpu_options.wgpu_setup {
        // The integrated GPU draws a grid easily, and a laptop's discrete one
        // stays asleep (eframe asks for the fast one). `WGPU_POWER_PREF=high`
        // still chooses it.
        setup.power_preference =
            wgpu::PowerPreference::from_env().unwrap_or(wgpu::PowerPreference::LowPower);
        setup.instance_descriptor.backends = backends;
        // Small GPU memory blocks: a grid needs little, and an integrated
        // GPU's memory is the computer's.
        let device = std::sync::Arc::clone(&setup.device_descriptor);
        setup.device_descriptor = std::sync::Arc::new(move |adapter| wgpu::DeviceDescriptor {
            memory_hints: wgpu::MemoryHints::MemoryUsage,
            ..device(adapter)
        });
    }
    eframe::NativeOptions {
        renderer,
        wgpu_options,
        centered: true,
        viewport: egui::ViewportBuilder::default()
            .with_decorations(app::native_window_frame())
            .with_inner_size([1_448.0, 900.0])
            .with_min_inner_size([900.0, 600.0]),
        ..Default::default()
    }
}
