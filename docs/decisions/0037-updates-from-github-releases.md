# 0037. Updates from GitHub releases, only when asked

- Status: accepted
- Date: 2026-12-14

## Context
Users had to find new releases and unpack them by hand. SECURITY.md required an ADR before PAVI made any network request of its own. Release builds are not code-signed, and each release has one archive per system with a `.sha256` file beside it.

## Decision
- **Only when asked.** "Check for updates" in the app's menu, `pavi-cli --check-update` and `pavi-cli --update`. No check at start, no timer, nothing sent but the request itself (user agent `pavi`).
- **What is read:** `api.github.com/repos/elshanhsynv/pavi/releases/latest` for the version number. Download URLs are built from that number and this repository, never taken from the answer. HTTPS only, redirects included.
- **Newer only.** A release is offered when its `major.minor.patch` is higher than the running one.
- **Checked before anything changes.** The archive must match the release's SHA-256. Only the entries named `pavi` and `pavi-cli` are unpacked, to names PAVI chooses.
- **What is replaced:** the running program, and the other one when it is in the same folder. Each old file is renamed aside, the new one takes its name, and every rename is undone if one fails. The old files are deleted at a later start, since Windows keeps a running program's file.
- **Where it lives:** `crates/update` (`pavi_update`), used by the app and the CLI, with `parquet_reader`'s HTTP client. `tar` is the one new dependency, for the Linux `.tar.gz`.

## Consequences
- **Trust:** the checksum catches a damaged or truncated download. It does not protect against someone who can publish a release in the repository, who would publish a matching checksum. Signed builds would be needed for that.
- **Release names are now an interface.** Installed versions look for `pavi-X.Y.Z-windows-x64.zip`, `pavi-X.Y.Z-linux-x64.tar.gz`, their `.sha256` files, and the program names inside. Changing any of them strands those versions.
- **Only Windows x64 and Linux x64** can update, as only they have builds. A folder the user can't write (a system-wide install) fails with the release page's address.
- **Only the programs are updated:** the README, changelog, completions and man page from the old archive stay as they were.
- **Versions up to 0.9.5** have no updater and must be replaced by hand once.
