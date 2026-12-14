//! `--check-update` and `--update` (ADR 0037).

use std::io::Write;

use anyhow::Result;
use pavi_update::{Program, Version};

use crate::progress::Progress;

const CURRENT: &str = env!("CARGO_PKG_VERSION");

/// Says whether a newer release exists and, with `install`, installs it.
pub fn run(install: bool, progress: &Progress, out: &mut impl Write) -> Result<()> {
    match pavi_update::check(CURRENT)? {
        None => writeln!(out, "pavi-cli {CURRENT} is up to date.")?,
        Some(version) if install => self::install(version, progress, out)?,
        Some(version) => writeln!(
            out,
            "PAVI {version} is available (this is {CURRENT}).\n\
             Install it with: pavi-cli --update\n\
             {}",
            pavi_update::release_page(version)
        )?,
    }
    Ok(())
}

fn install(version: Version, progress: &Progress, out: &mut impl Write) -> Result<()> {
    let replaced = pavi_update::install(
        Program::Cli,
        version,
        &mut |downloaded| {
            if let Some(total) = downloaded.total.filter(|total| *total > 0) {
                progress.share("Downloading", downloaded.bytes as f64 / total as f64);
            }
        },
        &|| false,
    );
    progress.clear();
    let replaced = replaced?;
    writeln!(out, "Updated to PAVI {version}:")?;
    for path in replaced {
        writeln!(out, "  {}", path.display())?;
    }
    Ok(())
}
