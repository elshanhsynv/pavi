//! Swapping new programs in for old ones.
//!
//! A running program can be renamed but not overwritten (Windows), so each old
//! file is moved aside before the new one takes its name, and put back if any
//! step fails. The moved-aside files are deleted at a later start, when nothing
//! runs from them.

use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};

/// A new file waiting to replace `target`. Dropping it removes the new file if
/// it never took the target's name.
pub(crate) struct Staged {
    target: PathBuf,
    new: PathBuf,
    old: PathBuf,
}

impl Staged {
    pub(crate) fn beside(target: &Path) -> Self {
        let with = |suffix: &str| {
            let mut name: OsString = target.file_name().unwrap_or_default().to_owned();
            name.push(format!(".{}.{suffix}", std::process::id()));
            target.with_file_name(name)
        };
        Self {
            target: target.to_path_buf(),
            new: with("new"),
            old: with("old"),
        }
    }

    pub(crate) fn new_file(&self) -> &Path {
        &self.new
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // Gone already once it has been renamed into place.
        let _ = fs::remove_file(&self.new);
    }
}

/// Replaces every target, or none of them.
pub(crate) fn replace(staged: Vec<Staged>) -> Result<Vec<PathBuf>> {
    let mut done: Vec<&Staged> = Vec::new();
    for file in &staged {
        if let Err(error) = swap(file) {
            for earlier in done.iter().rev() {
                // Best effort: the old program is at `old` whatever happens.
                let _ = fs::rename(&earlier.old, &earlier.target);
            }
            return Err(error);
        }
        done.push(file);
    }
    for file in &staged {
        // Fails while the old program runs (Windows); a later start removes it.
        let _ = fs::remove_file(&file.old);
    }
    Ok(staged.iter().map(|file| file.target.clone()).collect())
}

fn swap(file: &Staged) -> Result<()> {
    let target = file.target.display();
    fs::rename(&file.target, &file.old).with_context(|| format!("move {target} aside"))?;
    if let Err(error) = fs::rename(&file.new, &file.target) {
        let _ = fs::rename(&file.old, &file.target);
        return Err(error).with_context(|| format!("write {target}"));
    }
    Ok(())
}

/// Deletes what an earlier update left beside the running program. Cheap
/// enough for every start, and silent: there may be nothing to do.
pub fn remove_old_programs() {
    let folder = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    if let Some(folder) = folder {
        remove_leftovers(&folder);
    }
}

pub(crate) fn remove_leftovers(folder: &Path) {
    let Ok(entries) = fs::read_dir(folder) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_str().is_some_and(is_leftover) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// `pavi[-cli][.exe].<process id>.old` or `.new` of another process, and
/// nothing else.
fn is_leftover(name: &str) -> bool {
    let Some(rest) = name
        .strip_suffix(".old")
        .or_else(|| name.strip_suffix(".new"))
    else {
        return false;
    };
    let Some((program, id)) = rest.rsplit_once('.') else {
        return false;
    };
    matches!(program, "pavi" | "pavi.exe" | "pavi-cli" | "pavi-cli.exe")
        && !id.is_empty()
        && id.bytes().all(|byte| byte.is_ascii_digit())
        && id.parse() != Ok(std::process::id())
}
