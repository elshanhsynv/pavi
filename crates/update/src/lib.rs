//! Updating PAVI from its GitHub releases (ADR 0037).
//!
//! Nothing here runs unless the user asks: [`check`] reads the latest
//! release's version, and [`install`] downloads this system's archive, compares
//! it with the published SHA-256 and replaces `pavi` and `pavi-cli` beside the
//! running program. Both block on the network: call them off the UI thread.

mod archive;
mod replace;

use std::{
    fmt,
    io::Read,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, anyhow, bail, ensure};

pub use replace::remove_old_programs;

/// The repository whose releases are read. Downloads come from nowhere else.
const REPOSITORY: &str = "elshanhsynv/pavi";
/// Largest answer read from the releases API, which lists each asset.
const MAX_METADATA_BYTES: u64 = 1024 * 1024;
/// Largest release archive downloaded; it is held in memory until unpacked.
const MAX_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;
/// Largest checksum file read: one hash and one file name.
const MAX_CHECKSUM_BYTES: u64 = 1024;
/// Bytes read per step, between progress reports and cancellation checks.
const DOWNLOAD_STEP: usize = 64 * 1024;

/// A release version, `major.minor.patch`.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Version(u64, u64, u64);

impl Version {
    /// `0.9.5` or `v0.9.5`; `None` for anything else.
    pub fn parse(text: &str) -> Option<Self> {
        let mut parts = text.strip_prefix('v').unwrap_or(text).split('.');
        let mut next = || {
            let part = parts.next()?;
            part.bytes()
                .all(|byte| byte.is_ascii_digit())
                .then(|| part.parse().ok())?
        };
        let version = Self(next()?, next()?, next()?);
        parts.next().is_none().then_some(version)
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

/// The program asking to be updated.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Program {
    App,
    Cli,
}

impl Program {
    /// Its file name in the release archives.
    fn file_name(self) -> &'static str {
        match (self, cfg!(windows)) {
            (Self::App, true) => "pavi.exe",
            (Self::App, false) => "pavi",
            (Self::Cli, true) => "pavi-cli.exe",
            (Self::Cli, false) => "pavi-cli",
        }
    }
}

/// How far a download is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Downloaded {
    pub bytes: u64,
    /// The archive's size, when the server says.
    pub total: Option<u64>,
}

/// The page listing the releases, for downloading by hand.
pub fn releases_page() -> String {
    format!("https://github.com/{REPOSITORY}/releases/latest")
}

/// The notes of one release.
pub fn release_page(version: Version) -> String {
    format!("https://github.com/{REPOSITORY}/releases/tag/v{version}")
}

/// The latest release, if it is newer than `current`.
pub fn check(current: &str) -> Result<Option<Version>> {
    check_with(&Https, current)
}

/// Downloads `version` for this system, checks it, and replaces the running
/// program, and the other PAVI program when it is in the same folder. Returns
/// the files replaced. `cancelled` is asked between download steps; once the
/// files are being replaced it is too late.
pub fn install(
    program: Program,
    version: Version,
    progress: &mut dyn FnMut(Downloaded),
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<PathBuf>> {
    let running = std::env::current_exe().context("find the running program")?;
    let target = Target::current().with_context(|| {
        format!(
            "there is no download for this system; releases are at {}",
            releases_page()
        )
    })?;
    install_with(
        &Https, target, program, &running, version, progress, cancelled,
    )
}

/// What the releases provide a build for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Target {
    WindowsX64,
    LinuxX64,
}

impl Target {
    fn current() -> Option<Self> {
        if cfg!(all(windows, target_arch = "x86_64")) {
            Some(Self::WindowsX64)
        } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            Some(Self::LinuxX64)
        } else {
            None
        }
    }

    /// The archive's name, as `release.yml` writes it.
    fn archive(self, version: Version) -> String {
        match self {
            Self::WindowsX64 => format!("pavi-{version}-windows-x64.zip"),
            Self::LinuxX64 => format!("pavi-{version}-linux-x64.tar.gz"),
        }
    }
}

/// How bytes are fetched; tests give their own.
trait Fetch {
    /// The whole body at `url`, which may not exceed `limit` bytes.
    fn get(
        &self,
        url: &str,
        limit: u64,
        progress: &mut dyn FnMut(Downloaded),
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Vec<u8>>;
}

struct Https;

impl Fetch for Https {
    fn get(
        &self,
        url: &str,
        limit: u64,
        progress: &mut dyn FnMut(Downloaded),
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Vec<u8>> {
        let mut response = parquet_reader::remote::http_agent()
            .get(url)
            .config()
            // Redirects (GitHub serves assets from another host) stay HTTPS.
            .https_only(true)
            .build()
            .call()
            .with_context(|| format!("request {url}"))?;
        let status = response.status();
        ensure!(status.is_success(), "request {url}: {status}");
        let total = response.body().content_length();
        read_limited(
            response.body_mut().as_reader(),
            limit,
            total,
            progress,
            cancelled,
        )
        .with_context(|| format!("download {url}"))
    }
}

fn read_limited(
    mut reader: impl Read,
    limit: u64,
    total: Option<u64>,
    progress: &mut dyn FnMut(Downloaded),
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut step = vec![0; DOWNLOAD_STEP];
    loop {
        ensure!(!cancelled(), "the update was cancelled");
        let read = reader.read(&mut step)?;
        if read == 0 {
            return Ok(bytes);
        }
        bytes.extend_from_slice(&step[..read]);
        let so_far = u64::try_from(bytes.len())?;
        ensure!(so_far <= limit, "larger than the {limit}-byte limit");
        progress(Downloaded {
            bytes: so_far,
            total,
        });
    }
}

fn check_with(fetch: &dyn Fetch, current: &str) -> Result<Option<Version>> {
    let current = Version::parse(current).context("read this version's number")?;
    let url = format!("https://api.github.com/repos/{REPOSITORY}/releases/latest");
    let body = fetch
        .get(&url, MAX_METADATA_BYTES, &mut |_| {}, &|| false)
        .context("ask GitHub for the latest release")?;
    let release: serde_json::Value =
        serde_json::from_slice(&body).context("read GitHub's answer")?;
    let tag = release
        .get("tag_name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow!("GitHub's answer names no release"))?;
    let latest = Version::parse(tag)
        .with_context(|| format!("the latest release, {tag}, is not a version number"))?;
    Ok((latest > current).then_some(latest))
}

fn install_with(
    fetch: &dyn Fetch,
    target: Target,
    program: Program,
    running: &Path,
    version: Version,
    progress: &mut dyn FnMut(Downloaded),
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<PathBuf>> {
    let folder = running
        .parent()
        .context("find the running program's folder")?;
    // The running program, whatever it was renamed to, and its companion.
    let mut wanted = vec![(program.file_name(), running.to_path_buf())];
    let other = match program {
        Program::App => Program::Cli,
        Program::Cli => Program::App,
    };
    if folder.join(other.file_name()).is_file() {
        wanted.push((other.file_name(), folder.join(other.file_name())));
    }

    let archive = target.archive(version);
    let base = format!("https://github.com/{REPOSITORY}/releases/download/v{version}/{archive}");
    let checksum = fetch
        .get(
            &format!("{base}.sha256"),
            MAX_CHECKSUM_BYTES,
            &mut |_| {},
            cancelled,
        )
        .context("download the checksum")?;
    let bytes = fetch.get(&base, MAX_ARCHIVE_BYTES, progress, cancelled)?;
    verify(&bytes, &checksum, &archive)?;

    let staged = archive::unpack(target, &bytes, &wanted).context("unpack the download")?;
    if cancelled() {
        bail!("the update was cancelled");
    }
    replace::replace(staged).with_context(|| {
        format!(
            "replace the programs in {}; you can download the release from {}",
            folder.display(),
            release_page(version)
        )
    })
}

/// Fails unless `checksum` (`sha256sum`'s line) is `bytes`' SHA-256 for `name`.
fn verify(bytes: &[u8], checksum: &[u8], name: &str) -> Result<()> {
    let text = std::str::from_utf8(checksum).context("read the checksum")?;
    let mut words = text.split_whitespace();
    let (Some(expected), Some(named)) = (words.next(), words.next()) else {
        bail!("the checksum file is not a SHA-256 line");
    };
    ensure!(
        named.trim_start_matches('*') == name,
        "the checksum is for {named}, not {name}"
    );
    let actual: String = ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    ensure!(
        actual.eq_ignore_ascii_case(expected),
        "the download does not match its checksum; try again"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
