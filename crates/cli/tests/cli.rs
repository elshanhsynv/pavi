//! End-to-end tests: they run the built `pavi-cli` program as a user's shell
//! would, to check what only the real process shows: exit codes, what goes to
//! stdout and stderr, colour, a reader that stops early, standard input, and
//! files left on disk. Behaviour inside the program is tested next to the code
//! (`src/*.rs`); see docs/TESTING.md.

// This whole file is test code, helpers included; clippy.toml's
// allow-unwrap-in-tests only covers `#[test]` functions here.
#![expect(clippy::unwrap_used)]

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;

/// The program under test, built by Cargo for this test run.
const PAVI_CLI: &str = env!("CARGO_BIN_EXE_pavi-cli");

/// `pavi-cli` with a clean environment for colour and progress, so a test's
/// result doesn't depend on the shell it runs in.
fn pavi_cli() -> Command {
    let mut command = Command::new(PAVI_CLI);
    command
        .env_remove("CLICOLOR_FORCE")
        .env_remove("NO_COLOR")
        .env_remove("CLICOLOR");
    command
}

fn run(arguments: &[&str]) -> Output {
    pavi_cli().args(arguments).output().unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

/// A Parquet file of `rows` rows: `id` 0.., `name` "row <id>".
fn fixture(folder: &Path, rows: i64) -> PathBuf {
    let path = folder.join("rows.parquet");
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|id| format!("row {id}")),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    path
}

fn text(path: &Path) -> &str {
    path.to_str().unwrap()
}

#[test]
fn exits_0_on_success_1_on_failure_and_2_on_bad_arguments() {
    let folder = tempfile::tempdir().unwrap();
    let file = fixture(folder.path(), 5);

    let ok = run(&[text(&file), "--count"]);
    assert_eq!(ok.status.code(), Some(0), "{}", stderr(&ok));
    assert_eq!(stdout(&ok), "5\n");
    assert!(ok.stderr.is_empty(), "{}", stderr(&ok));

    let missing = run(&[text(&folder.path().join("missing.parquet"))]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(missing.stdout.is_empty());
    assert!(
        stderr(&missing).starts_with("Error: open "),
        "{}",
        stderr(&missing)
    );

    let bad_filter = run(&[text(&file), "--filter", "nope > 1"]);
    assert_eq!(bad_filter.status.code(), Some(1));
    assert!(bad_filter.stdout.is_empty(), "printed before failing");

    for arguments in [
        &["--bogus"][..],
        &[],
        &[text(&file), "--count", "--head", "1"],
    ] {
        let usage = run(arguments);
        assert_eq!(usage.status.code(), Some(2), "{arguments:?}");
        assert!(stderr(&usage).contains("Usage: pavi-cli"), "{arguments:?}");
    }
}

#[test]
fn colours_errors_only_when_asked_on_a_pipe() {
    let folder = tempfile::tempdir().unwrap();
    let missing = folder.path().join("missing.parquet");

    // A pipe is not a terminal: no colour codes.
    let plain = run(&[text(&missing)]);
    assert!(!plain.stderr.contains(&0x1b), "{}", stderr(&plain));

    let forced = pavi_cli()
        .arg(text(&missing))
        .env("CLICOLOR_FORCE", "1")
        .output()
        .unwrap();
    assert!(
        stderr(&forced).starts_with("\u{1b}["),
        "{:?}",
        stderr(&forced)
    );

    // NO_COLOR wins over CLICOLOR_FORCE.
    let neither = pavi_cli()
        .arg(text(&missing))
        .env("CLICOLOR_FORCE", "1")
        .env("NO_COLOR", "1")
        .output()
        .unwrap();
    assert!(!neither.stderr.contains(&0x1b), "{}", stderr(&neither));
}

#[test]
fn stops_quietly_with_0_when_the_reader_closes_the_pipe() {
    let folder = tempfile::tempdir().unwrap();
    // Several MB of CSV: far more than a pipe holds, so pavi-cli is still
    // writing when the reader goes away.
    let file = fixture(folder.path(), 300_000);
    let mut child = pavi_cli()
        .args([text(&file), "--format", "csv"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    // Read the first bytes, as `| head -c 100` would, then close the pipe.
    let mut stdout = child.stdout.take().unwrap();
    let mut first = [0_u8; 100];
    stdout.read_exact(&mut first).unwrap();
    assert!(first.starts_with(b"id,name\n0,row 0\n"));
    drop(stdout);

    let status = child.wait().unwrap();
    let mut errors = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut errors)
        .unwrap();
    assert_eq!(status.code(), Some(0), "{errors}");
    assert!(errors.is_empty(), "{errors}");
}

#[test]
fn reads_standard_input() {
    let mut child = pavi_cli()
        .args(["-", "--count", "--filter", "a > 1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"a,b\n1,x\n2,y\n3,z\n")
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(String::from_utf8(output.stdout).unwrap(), "2\n");
}

#[test]
fn writes_output_files_only_when_complete() {
    let folder = tempfile::tempdir().unwrap();
    let file = fixture(folder.path(), 5);

    let csv = folder.path().join("out.csv");
    let written = run(&[
        text(&file),
        "-o",
        text(&csv),
        "--columns",
        "name",
        "-n",
        "2",
    ]);
    assert_eq!(written.status.code(), Some(0), "{}", stderr(&written));
    assert!(written.stdout.is_empty());
    assert_eq!(
        std::fs::read_to_string(&csv).unwrap(),
        "name\nrow 0\nrow 1\n"
    );

    // A failing run leaves neither the target nor a temporary file.
    let failed = folder.path().join("failed.csv");
    let failing = run(&[text(&file), "-o", text(&failed), "--filter", "nope > 1"]);
    assert_eq!(failing.status.code(), Some(1));
    assert!(!failed.exists());
    let mut names = std::fs::read_dir(folder.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, ["out.csv", "rows.parquet"]);

    // Never over the file being read.
    let over_input = run(&[text(&file), "-o", text(&file), "--format", "parquet"]);
    assert_eq!(over_input.status.code(), Some(1));
    assert!(stderr(&over_input).contains("is the file being read"));
}

#[test]
fn prints_help_version_completions_and_the_manual_page() {
    let help = run(&["-h"]);
    assert_eq!(help.status.code(), Some(0));
    for heading in ["Choosing rows:", "Output:", "Examples:"] {
        assert!(stdout(&help).contains(heading), "{heading}");
    }
    assert!(!help.stdout.contains(&0x1b), "colour codes in piped help");

    let version = run(&["--version"]);
    assert_eq!(
        stdout(&version).trim(),
        format!("pavi-cli {}", env!("CARGO_PKG_VERSION"))
    );

    let bash = run(&["--completions", "bash"]);
    assert_eq!(bash.status.code(), Some(0));
    assert!(
        stdout(&bash).contains("complete -F _pavi__cli"),
        "{}",
        stdout(&bash)
    );

    let man = run(&["--man"]);
    assert_eq!(man.status.code(), Some(0));
    assert!(stdout(&man).contains(".TH pavi-cli 1"));
}

/// Refused before anything is asked of the network.
#[test]
fn update_options_take_nothing_else() {
    for arguments in [
        &["--update", "file.parquet"][..],
        &["--check-update", "--update"],
    ] {
        let output = run(arguments);
        assert_eq!(output.status.code(), Some(2), "{arguments:?}");
    }
}

/// A store that speaks enough of S3's protocol for PAVI: signed requests, listings
/// of two objects a page and ranges. It serves the files below `root` as the bucket
/// `lake`, which is in `eu-north-1`, and counts the requests it answers.
fn object_store(root: PathBuf) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let (root, counter) = (root.clone(), Arc::clone(&counter));
            std::thread::spawn(move || {
                let _ = answer(stream, &root, &counter);
            });
        }
    });
    (format!("http://{address}"), requests)
}

fn answer(mut stream: TcpStream, root: &Path, counter: &AtomicUsize) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let (mut path, mut range, mut region) = (String::new(), None, false);
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 {
                return Ok(());
            }
            if line == "\r\n" {
                break;
            }
            let lower = line.to_ascii_lowercase();
            if let Some(rest) = line.strip_prefix("GET /lake/") {
                path = rest.split(' ').next().unwrap().to_owned();
            } else if let Some(bytes) = lower.strip_prefix("range: bytes=") {
                let (first, last) = bytes.trim().split_once('-').unwrap();
                range = Some((
                    first.parse::<usize>().unwrap(),
                    last.parse::<usize>().unwrap(),
                ));
            }
            region |= lower.starts_with("authorization:") && lower.contains("/eu-north-1/s3/");
        }
        counter.fetch_add(1, Ordering::Relaxed);
        let (status, headers, body) = if !region {
            let header = "x-amz-bucket-region: eu-north-1\r\n".to_owned();
            ("400 Bad Request", header, Vec::new())
        } else if let Some(query) = path.strip_prefix('?') {
            ("200 OK", String::new(), listing(root, query))
        } else {
            let file = root.join(path.replace("%20", " ").replace("%3D", "="));
            match (std::fs::read(file), range) {
                (Ok(bytes), Some((first, last))) if first < bytes.len() => {
                    let last = last.min(bytes.len() - 1);
                    let header = format!("Content-Range: bytes {first}-{last}/{}\r\n", bytes.len());
                    let part = bytes[first..=last].to_vec();
                    ("206 Partial Content", header, part)
                }
                _ => ("404 Not Found", String::new(), Vec::new()),
            }
        };
        let head = format!(
            "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(&[head.as_bytes(), &body].concat())?;
    }
}

fn listing(root: &Path, query: &str) -> Vec<u8> {
    fn walk(folder: &Path, below: &str, objects: &mut Vec<(String, u64)>) {
        for entry in std::fs::read_dir(folder).unwrap().flatten() {
            let name = format!("{below}{}", entry.file_name().to_str().unwrap());
            if entry.path().is_dir() {
                walk(&entry.path(), &format!("{name}/"), objects);
            } else {
                objects.push((name, entry.metadata().unwrap().len()));
            }
        }
    }
    let parameter = |name: &str| {
        let value = query.split('&').find_map(|part| part.strip_prefix(name));
        value
            .unwrap_or_default()
            .replace("%2F", "/")
            .replace("%3D", "=")
            .replace("%20", " ")
    };
    let (prefix, after) = (parameter("prefix="), parameter("continuation-token="));
    let page = parameter("max-keys=").parse::<usize>().unwrap().min(2);
    let mut objects = Vec::new();
    walk(root, "", &mut objects);
    objects.retain(|(name, _)| name.starts_with(&prefix) && *name > after);
    objects.sort();
    let mut xml = "<ListBucketResult><EncodingType>url</EncodingType>".to_owned();
    for (name, size) in objects.iter().take(page) {
        let name = name.replace(' ', "+").replace('=', "%3D");
        xml += &format!("<Contents><Key>{name}</Key><Size>{size}</Size></Contents>");
    }
    if objects.len() > page {
        let next = &objects[page - 1].0;
        xml += &format!("<NextContinuationToken>{next}</NextContinuationToken>");
    }
    (xml + "</ListBucketResult>").into_bytes()
}

#[test]
fn a_remote_folder_reads_like_the_local_one() {
    let bucket = tempfile::tempdir().unwrap();
    let root = bucket.path();
    let copy = |rows: i64, to: &str| {
        let to = root.join(to);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::rename(fixture(root, rows), to).unwrap();
    };
    copy(3, "plain/day=2024-01-01/a b.parquet");
    copy(2, "plain/day=2024-01-02/a.parquet");
    copy(1, "plain/day=2024-01-02/_hidden.parquet");
    copy(1, "plain/day=2024-01-02-x/b.parquet");
    // A Delta table that replaced `old`, with a row of `new` deleted by a vector
    // (the one Databricks wrote for rows 0 and 9).
    copy(4, "table/old.parquet");
    copy(12, "table/BH/new.parquet");
    std::fs::write(
        root.join("table/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"),
        [
            0x01, 0x00, 0x00, 0x00, 0x24, 0xd1, 0xd3, 0x39, 0x64, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x3a, 0x30, 0x00, 0x00, 0x01, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x01, 0x00, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, 0x2a,
            0x67, 0x18, 0x46,
        ],
    )
    .unwrap();
    std::fs::create_dir(root.join("table/_delta_log")).unwrap();
    let log = |version: u32, lines: &str| {
        let path = root.join(format!("table/_delta_log/{version:020}.json"));
        std::fs::write(path, lines).unwrap();
    };
    log(
        0,
        r#"{"protocol":{"minReaderVersion":3,"readerFeatures":["deletionVectors"]}}
{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"name\",\"type\":\"string\"}]}"}}
{"add":{"path":"old.parquet"}}"#,
    );
    log(
        1,
        r#"{"remove":{"path":"old.parquet"}}
{"add":{"path":"BH/new.parquet","deletionVector":{"storageType":"u","pathOrInlineDv":"^-aqEH.-t@S}K{vb[*k^","offset":1,"sizeInBytes":36,"cardinality":2}}}"#,
    );

    let (endpoint, requests) = object_store(root.to_owned());
    let remote = |arguments: &[&str]| {
        pavi_cli()
            .args(arguments)
            .env("AWS_ENDPOINT_URL", &endpoint)
            .env("AWS_ACCESS_KEY_ID", "key")
            .env("AWS_SECRET_ACCESS_KEY", "secret")
            .env("AWS_REGION", "us-east-1")
            .output()
            .unwrap()
    };
    for (folder, url, rows) in [
        ("plain", "s3://lake/plain/", 6),
        // Without the slash it could be an object, and is looked for first.
        ("plain", "s3://lake/plain", 6),
        ("table", "s3://lake/table", 10),
    ] {
        let local = run(&[text(&root.join(folder)), "--format", "jsonl"]);
        let output = remote(&[url, "--format", "jsonl"]);
        assert!(output.status.success(), "{url}: {}", stderr(&output));
        assert_eq!(stdout(&output), stdout(&local), "{url}");
        assert_eq!(stdout(&output).lines().count(), rows, "{url}");
    }
    let filtered = remote(&["s3://lake/plain", "--count", "--filter", "day = 2024-01-01"]);
    assert_eq!(stdout(&filtered), "3\n");

    for (url, message) in [
        ("s3://lake/nothing", "nothing was not found"),
        ("s3://lake/nothing/", "holds no .parquet files"),
        ("s3://lake", "table/ is a Delta table"),
        (
            "s3://lake/table/BH",
            "holds only some files of the Delta table",
        ),
    ] {
        let output = remote(&[url, "--count"]);
        assert_eq!(output.status.code(), Some(1), "{url}");
        assert!(
            stderr(&output).contains(message),
            "{url}: {}",
            stderr(&output)
        );
    }

    // A file more takes one request more: the one that reads its footer.
    let count = |url: &str| {
        let before = requests.load(Ordering::Relaxed);
        assert!(remote(&[url, "--count"]).status.success());
        requests.load(Ordering::Relaxed) - before
    };
    let first = count("s3://lake/plain/day=2024-01-01/");
    copy(1, "plain/day=2024-01-01/z.parquet");
    assert_eq!(count("s3://lake/plain/day=2024-01-01/"), first + 1);
}

/// Checking the dictionaries of a file must not cost a request for each row group
/// before the first row.
#[test]
fn a_remote_preview_reads_only_the_row_groups_it_shows() {
    let bucket = tempfile::tempdir().unwrap();
    let path = bucket.path().join("groups.parquet");
    // 40 row groups of 8,000 scattered numbers: about 5 MB, read 1 MB at a time.
    let group = |group: i64| {
        let ids = (0..8_000)
            .map(|row| (group * 8_000 + row).wrapping_mul(0x9E37_79B9_7F4A_7C15_u64.cast_signed()));
        let ids = Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef;
        RecordBatch::try_from_iter(vec![("id", ids)]).unwrap()
    };
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), group(0).schema(), None).unwrap();
    for index in 0..40 {
        writer.write(&group(index)).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();

    let (endpoint, requests) = object_store(bucket.path().to_owned());
    let count = |arguments: &[&str]| {
        let before = requests.load(Ordering::Relaxed);
        let output = pavi_cli()
            .arg("s3://lake/groups.parquet")
            .args(arguments)
            .env("AWS_ENDPOINT_URL", &endpoint)
            .env("AWS_ACCESS_KEY_ID", "key")
            .env("AWS_SECRET_ACCESS_KEY", "secret")
            .env("AWS_REGION", "eu-north-1")
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        (stdout(&output), requests.load(Ordering::Relaxed) - before)
    };
    let (_, open) = count(&["--count"]);
    let (rows, preview) = count(&["--head", "2", "--format", "csv"]);
    assert_eq!(rows.lines().count(), 3);
    assert!(preview <= open + 3, "{preview} requests, {open} to open");
    let (rows, _) = count(&["--format", "csv"]);
    let local = run(&[text(&path), "--format", "csv"]);
    assert!(rows == stdout(&local), "the remote rows differ");
}
