use std::{collections::HashMap, fs, io::Write};

use tempfile::TempDir;

use super::*;

/// Answers each URL with fixed bytes.
struct Fake(HashMap<String, Vec<u8>>);

impl Fetch for Fake {
    fn get(
        &self,
        url: &str,
        limit: u64,
        progress: &mut dyn FnMut(Downloaded),
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Vec<u8>> {
        let body = self.0.get(url).with_context(|| format!("no {url}"))?;
        read_limited(body.as_slice(), limit, None, progress, cancelled)
    }
}

const NEW: Version = Version(1, 2, 3);
const TARGETS: [Target; 2] = [Target::WindowsX64, Target::LinuxX64];

fn latest(tag: &str) -> Fake {
    Fake(HashMap::from([(
        format!("https://api.github.com/repos/{REPOSITORY}/releases/latest"),
        format!(r#"{{"tag_name":"{tag}"}}"#).into_bytes(),
    )]))
}

fn archive_of(target: Target, files: &[(&str, &str)]) -> Vec<u8> {
    match target {
        Target::WindowsX64 => {
            let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
            for (name, text) in files {
                zip.start_file(*name, zip::write::SimpleFileOptions::default())
                    .unwrap();
                zip.write_all(text.as_bytes()).unwrap();
            }
            zip.finish().unwrap().into_inner()
        }
        Target::LinuxX64 => {
            let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            let mut tar = tar::Builder::new(encoder);
            for (name, text) in files {
                let mut header = tar::Header::new_gnu();
                header.set_size(text.len() as u64);
                header.set_mode(0o755);
                header.set_cksum();
                let path = format!("pavi-{NEW}-linux-x64/{name}");
                tar.append_data(&mut header, path, text.as_bytes()).unwrap();
            }
            tar.into_inner().unwrap().finish().unwrap()
        }
    }
}

/// A release whose archive holds both programs, with `checksum_of` hashed.
fn release(target: Target, checksum_of: Option<&[u8]>) -> Fake {
    let cli = Program::Cli.file_name();
    let app = Program::App.file_name();
    let archive = archive_of(target, &[(app, "new app"), (cli, "new cli")]);
    let name = target.archive(NEW);
    let hash: String = ring::digest::digest(&ring::digest::SHA256, checksum_of.unwrap_or(&archive))
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let base = format!("https://github.com/{REPOSITORY}/releases/download/v{NEW}/{name}");
    Fake(HashMap::from([
        (
            format!("{base}.sha256"),
            format!("{hash}  {name}\n").into_bytes(),
        ),
        (base, archive),
    ]))
}

fn installed(programs: &[Program]) -> TempDir {
    let folder = TempDir::new().unwrap();
    for program in programs {
        fs::write(folder.path().join(program.file_name()), "old").unwrap();
    }
    folder
}

fn run(fetch: &Fake, target: Target, folder: &TempDir, program: Program) -> Result<Vec<PathBuf>> {
    install_with(
        fetch,
        target,
        program,
        &folder.path().join(program.file_name()),
        NEW,
        &mut |_| {},
        &|| false,
    )
}

fn names(folder: &TempDir) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn read(folder: &TempDir, program: Program) -> String {
    fs::read_to_string(folder.path().join(program.file_name())).unwrap()
}

#[test]
fn versions_compare_by_number() {
    assert!(Version::parse("v0.10.0") > Version::parse("0.9.5"));
    assert_eq!(Version::parse("1.2.3"), Some(NEW));
    for bad in ["1.2", "1.2.3.4", "1.2.x", "+1.2.3", "1.2.3-rc1", ""] {
        assert_eq!(Version::parse(bad), None, "{bad}");
    }
}

#[test]
fn only_a_newer_release_is_offered() {
    assert_eq!(check_with(&latest("v1.2.3"), "1.2.2").unwrap(), Some(NEW));
    assert_eq!(check_with(&latest("v1.2.3"), "1.2.3").unwrap(), None);
    assert_eq!(check_with(&latest("v1.2.3"), "2.0.0").unwrap(), None);
    assert!(check_with(&latest("nightly"), "1.0.0").is_err());
}

#[test]
fn replaces_both_programs_and_leaves_nothing_behind() {
    for target in TARGETS {
        let folder = installed(&[Program::App, Program::Cli]);
        let replaced = run(&release(target, None), target, &folder, Program::Cli).unwrap();
        assert_eq!(replaced.len(), 2, "{target:?}");
        assert_eq!(read(&folder, Program::App), "new app");
        assert_eq!(read(&folder, Program::Cli), "new cli");
        assert_eq!(names(&folder).len(), 2, "{:?}", names(&folder));
    }
}

#[test]
fn does_not_add_a_program_that_was_not_there() {
    for target in TARGETS {
        let folder = installed(&[Program::App]);
        run(&release(target, None), target, &folder, Program::App).unwrap();
        assert_eq!(names(&folder), [Program::App.file_name()]);
        assert_eq!(read(&folder, Program::App), "new app");
    }
}

#[test]
fn a_wrong_checksum_changes_nothing() {
    for target in TARGETS {
        let folder = installed(&[Program::App, Program::Cli]);
        let fake = release(target, Some(b"something else"));
        let error = run(&fake, target, &folder, Program::App).unwrap_err();
        assert!(error.to_string().contains("checksum"), "{error:#}");
        assert_eq!(read(&folder, Program::App), "old");
        assert_eq!(names(&folder).len(), 2);
    }
}

#[test]
fn an_archive_without_the_program_changes_nothing() {
    for target in TARGETS {
        let folder = installed(&[Program::App]);
        let archive = archive_of(target, &[("README.md", "hello")]);
        let wanted = [(Program::App.file_name(), folder.path().join("pavi"))];
        assert!(archive::unpack(target, &archive, &wanted).is_err());
        assert_eq!(names(&folder), [Program::App.file_name()]);
    }
}

#[test]
fn a_failed_swap_restores_the_earlier_one() {
    let folder = installed(&[Program::App]);
    let first = folder.path().join(Program::App.file_name());
    let staged = replace::Staged::beside(&first);
    fs::write(staged.new_file(), "new").unwrap();
    // There is no file to move aside for the second.
    let second = replace::Staged::beside(&folder.path().join("missing"));
    assert!(replace::replace(vec![staged, second]).is_err());
    assert_eq!(read(&folder, Program::App), "old");
    assert_eq!(names(&folder), [Program::App.file_name()]);
}

#[test]
fn cancelling_stops_before_anything_is_replaced() {
    let folder = installed(&[Program::App]);
    let target = Target::LinuxX64;
    let result = install_with(
        &release(target, None),
        target,
        Program::App,
        &folder.path().join(Program::App.file_name()),
        NEW,
        &mut |_| {},
        &|| true,
    );
    assert!(result.is_err());
    assert_eq!(read(&folder, Program::App), "old");
}

#[test]
fn a_download_over_the_limit_is_refused() {
    let body = [0_u8; 100];
    let read = read_limited(body.as_slice(), 99, None, &mut |_| {}, &|| false);
    assert!(read.is_err());
}

#[test]
fn removes_only_what_updates_leave() {
    let folder = TempDir::new().unwrap();
    let kept = [
        "pavi",
        "pavi.exe",
        "notes.old",
        "pavi.old",
        "pavi.exe.x.old",
    ];
    let removed = ["pavi.12.old", "pavi.exe.7.old", "pavi-cli.exe.7.new"];
    // This process may be updating: its own files stay.
    let own = format!("pavi.{}.new", std::process::id());
    let mut kept = kept.to_vec();
    kept.push(&own);
    for name in kept.iter().chain(&removed) {
        fs::write(folder.path().join(name), "x").unwrap();
    }
    replace::remove_leftovers(folder.path());
    let mut expected = kept;
    expected.sort_unstable();
    assert_eq!(names(&folder), expected);
}
