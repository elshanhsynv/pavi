//! Taking the programs out of a release archive.
//!
//! Only entries with the wanted names are read, and they are written to names
//! chosen here, so an archive's paths never decide where anything goes.

use std::{
    fs::File,
    io::{Cursor, Read, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};

use crate::{Target, replace::Staged};

/// Largest program unpacked from an archive.
const MAX_PROGRAM_BYTES: u64 = 512 * 1024 * 1024;

/// Writes each wanted `(name in the archive, file to replace)` to a new file
/// beside the one it replaces. Nothing is replaced yet.
pub(crate) fn unpack(
    target: Target,
    bytes: &[u8],
    wanted: &[(&str, PathBuf)],
) -> Result<Vec<Staged>> {
    let mut staged = Vec::new();
    match target {
        Target::WindowsX64 => {
            let mut zip = zip::ZipArchive::new(Cursor::new(bytes))?;
            for (name, replaces) in wanted {
                let entry = zip
                    .by_name(name)
                    .with_context(|| format!("find {name} in the archive"))?;
                staged.push(Staged::write(entry, replaces)?);
            }
        }
        Target::LinuxX64 => {
            let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(bytes));
            for entry in tar.entries()? {
                let entry = entry?;
                if !entry.header().entry_type().is_file() {
                    continue;
                }
                // `pavi-X.Y.Z-linux-x64/<name>`; deeper files are not programs.
                let path = entry.path()?.into_owned();
                let found = wanted.iter().find(|(name, _)| {
                    path.components().count() == 2
                        && path.file_name().is_some_and(|file| file == *name)
                });
                if let Some((_, replaces)) = found {
                    staged.push(Staged::write(entry, replaces)?);
                }
            }
            ensure!(staged.len() == wanted.len(), "the archive lacks a program");
        }
    }
    Ok(staged)
}

impl Staged {
    /// `source` as a new, runnable file beside `replaces`.
    fn write(source: impl Read, replaces: &Path) -> Result<Self> {
        let staged = Staged::beside(replaces);
        let mut file = File::create(staged.new_file())
            .with_context(|| format!("create {}", staged.new_file().display()))?;
        let written = std::io::copy(&mut source.take(MAX_PROGRAM_BYTES + 1), &mut file)?;
        ensure!(written <= MAX_PROGRAM_BYTES, "a program is too large");
        file.flush()?;
        file.sync_all()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o755))?;
        }
        Ok(staged)
    }
}
