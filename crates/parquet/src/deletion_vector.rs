//! Delta deletion vectors (ADR 0039): which rows of a data file a table no longer
//! holds. Each is a 64-bit Roaring bitmap of row numbers, kept in the log itself or
//! in a `.bin` file next to the data.
//!
//! The bytes are untrusted: every length is checked against the bytes there are,
//! and what they decode to is bounded by [`MAX_DELETED_ROWS_BYTES`].

use std::{
    collections::BTreeMap,
    io::{Read, Seek, SeekFrom},
    ops::Range,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;

use crate::delta;

/// Memory for the deleted rows of all of a table's files together: 8 KB for each
/// stretch of 65,536 rows that has any. Also the most one vector's bytes may be.
pub const MAX_DELETED_ROWS_BYTES: usize = 256 * 1024 * 1024;

/// Rows one block covers, as one Roaring container does.
const BLOCK_ROWS: u64 = 1 << 16;
const BLOCK_WORDS: usize = 1024;
const BLOCK_BYTES: usize = BLOCK_WORDS * 8;

/// First four bytes of a vector: a 64-bit Roaring bitmap in the portable format.
const MAGIC: u32 = 1_681_511_377;
/// First bytes of a 32-bit bitmap without, and with, run containers.
const COOKIE: u32 = 12_346;
const RUN_COOKIE: u32 = 12_347;
/// A bitmap with run containers lists their offsets only from this many containers.
const OFFSETS_FROM: usize = 4;
/// A container with more rows than this is a bitmap, not a list.
const MAX_LIST_ROWS: usize = 4096;

/// A vector as the log describes it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DeletionVector {
    storage: Storage,
    size: usize,
    /// How many rows it deletes.
    rows: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Storage {
    /// In the log, as base 85 text.
    Inline(String),
    /// In a file, relative to the table's folder, from this byte on.
    File(PathBuf, u64),
}

/// What tells two vectors of one data file apart.
pub(crate) fn vector_id(vector: &Value) -> Result<String> {
    let offset = vector.get("offset").and_then(Value::as_i64).unwrap_or(0);
    Ok(format!(
        "{}{}@{offset}",
        delta::text(vector, "storageType")?,
        delta::text(vector, "pathOrInlineDv")?
    ))
}

impl DeletionVector {
    pub(crate) fn parse(vector: &Value) -> Result<Self> {
        let number = |name: &str| {
            vector
                .get(name)
                .and_then(Value::as_u64)
                .ok_or_else(|| anyhow!("it has no {name}"))
        };
        let size = usize::try_from(number("sizeInBytes")?)
            .ok()
            .filter(|size| *size <= MAX_DELETED_ROWS_BYTES)
            .ok_or_else(|| {
                anyhow!(
                    "it is larger than {} MB",
                    MAX_DELETED_ROWS_BYTES / (1024 * 1024)
                )
            })?;
        let place = delta::text(vector, "pathOrInlineDv")?;
        let storage = match delta::text(vector, "storageType")? {
            "i" => Storage::Inline(place.to_owned()),
            "u" => {
                let offset = match vector.get("offset") {
                    None | Some(Value::Null) => 0,
                    Some(_) => number("offset")?,
                };
                Storage::File(delta::relative_path(&file_name(place)?)?, offset)
            }
            "p" => bail!("it is outside the table's folder (a shallow clone)"),
            other => bail!("it is stored in an unknown way ({other:?})"),
        };
        Ok(Self {
            storage,
            size,
            rows: number("cardinality")?,
        })
    }

    /// The rows it deletes. `root` is the table's folder; `bytes_left` is what is
    /// left of [`MAX_DELETED_ROWS_BYTES`].
    pub(crate) fn read(&self, root: &Path, bytes_left: &mut usize) -> Result<DeletedRows> {
        let bytes = match &self.storage {
            Storage::Inline(text) => {
                let mut bytes = base85(text)?;
                // Padded to a multiple of four.
                if bytes.len() < self.size || bytes.len() - self.size > 3 {
                    bail!("it holds {} bytes, not {}", bytes.len(), self.size);
                }
                bytes.truncate(self.size);
                bytes
            }
            Storage::File(path, offset) => {
                let path = root.join(path);
                read_stored(&path, *offset, self.size)
                    .with_context(|| format!("read {}", path.display()))?
            }
        };
        let rows = decode(&bytes, bytes_left)?;
        if rows.len() != self.rows {
            bail!(
                "it deletes {} rows, but the log says {}",
                rows.len(),
                self.rows
            );
        }
        Ok(rows)
    }
}

/// `<prefix><UUID in base 85>` → `<prefix>/deletion_vector_<UUID>.bin`.
fn file_name(text: &str) -> Result<String> {
    const UUID_TEXT: usize = 20;
    let (prefix, uuid) = text
        .len()
        .checked_sub(UUID_TEXT)
        .and_then(|at| text.split_at_checked(at))
        .ok_or_else(|| anyhow!("its file name {text:?} is not valid"))?;
    let mut name = String::new();
    for (index, byte) in base85(uuid)?.into_iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            name.push('-');
        }
        name.push_str(&format!("{byte:02x}"));
    }
    let folder = if prefix.is_empty() { "" } else { "/" };
    Ok(format!("{prefix}{folder}deletion_vector_{name}.bin"))
}

/// Decodes Z85: five characters for every four bytes.
fn base85(text: &str) -> Result<Vec<u8>> {
    const DIGITS: &[u8; 85] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    let bad = || anyhow!("it is not valid base 85 text");
    if !text.len().is_multiple_of(5) {
        return Err(bad());
    }
    let mut bytes = Vec::with_capacity(text.len() / 5 * 4);
    for group in text.as_bytes().chunks(5) {
        let mut value = 0_u32;
        for character in group {
            let digit = DIGITS
                .iter()
                .position(|digit| digit == character)
                .and_then(|digit| u32::try_from(digit).ok())
                .ok_or_else(bad)?;
            value = value
                .checked_mul(85)
                .and_then(|value| value.checked_add(digit))
                .ok_or_else(bad)?;
        }
        bytes.extend(value.to_be_bytes());
    }
    Ok(bytes)
}

/// Reads one vector from a `.bin` file: its size, its bytes, and their CRC-32.
fn read_stored(path: &Path, offset: u64, size: usize) -> Result<Vec<u8>> {
    let mut file = crate::remote::open_any(path)?;
    let mut version = [0];
    file.read_exact(&mut version)?;
    if version != [1] {
        bail!("its format is version {}; PAVI reads version 1", version[0]);
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut word = [0; 4];
    file.read_exact(&mut word)?;
    let stored = u32::from_be_bytes(word);
    if usize::try_from(stored).ok() != Some(size) {
        bail!("it holds {stored} bytes, but the log says {size}");
    }
    let mut bytes = Vec::new();
    // Grows with the bytes there are, not with the size the log claims.
    (&mut file)
        .take(u64::from(stored))
        .read_to_end(&mut bytes)?;
    if bytes.len() != size {
        bail!("the file ends early");
    }
    file.read_exact(&mut word)?;
    if crc32fast::hash(&bytes) != u32::from_be_bytes(word) {
        bail!("its checksum is wrong: the file is damaged");
    }
    Ok(bytes)
}

/// Little-endian reads that stop at the end of the bytes.
struct Bytes<'a>(&'a [u8]);

impl<'a> Bytes<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self
            .0
            .split_at_checked(length)
            .ok_or_else(|| anyhow!("it ends early"))?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into()?)
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }
}

type Words = Box<[u64; BLOCK_WORDS]>;

fn decode(bytes: &[u8], bytes_left: &mut usize) -> Result<DeletedRows> {
    let mut bytes = Bytes(bytes);
    let magic = bytes.u32()?;
    if magic != MAGIC {
        bail!("it has an unknown format ({magic})");
    }
    let bitmaps = u64::from_le_bytes(bytes.array()?);
    let mut blocks = BTreeMap::new();
    // Each bitmap takes bytes, so a false count ends with an error soon.
    for _ in 0..bitmaps {
        let high = bytes.u32()?;
        decode_bitmap(&mut bytes, u64::from(high) << 16, &mut blocks, bytes_left)?;
    }
    Ok(DeletedRows::new(blocks))
}

/// Reads one 32-bit Roaring bitmap; `first_block` is the block of its row 0.
fn decode_bitmap(
    bytes: &mut Bytes<'_>,
    first_block: u64,
    blocks: &mut BTreeMap<u64, Words>,
    bytes_left: &mut usize,
) -> Result<()> {
    let cookie = bytes.u32()?;
    let (containers, runs) = if cookie & 0xffff == RUN_COOKIE {
        let containers = usize::try_from(cookie >> 16)? + 1;
        (containers, bytes.take(containers.div_ceil(8))?)
    } else if cookie == COOKIE {
        let containers = usize::try_from(bytes.u32()?)?;
        if containers > 1 << 16 {
            bail!("a bitmap claims {containers} containers");
        }
        (containers, &[][..])
    } else {
        bail!("a bitmap has an unknown format ({cookie})");
    };
    let headers = bytes.take(containers * 4)?;
    if runs.is_empty() || containers >= OFFSETS_FROM {
        // Where each container starts: they are read in order anyway.
        bytes.take(containers * 4)?;
    }
    for (index, header) in headers.as_chunks::<4>().0.iter().enumerate() {
        let mut header = Bytes(header);
        let block = first_block + u64::from(header.u16()?);
        let rows = usize::from(header.u16()?) + 1;
        let words = match blocks.entry(block) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                *bytes_left = bytes_left.checked_sub(BLOCK_BYTES).ok_or_else(|| {
                    anyhow!(
                        "the table's deleted rows need more than {} MB of memory",
                        MAX_DELETED_ROWS_BYTES / (1024 * 1024)
                    )
                })?;
                entry.insert(Box::new([0; BLOCK_WORDS]))
            }
        };
        let run = runs
            .get(index / 8)
            .is_some_and(|flags| flags & (1 << (index % 8)) != 0);
        if run {
            for _ in 0..bytes.u16()? {
                let start = bytes.u16()?;
                let end = start
                    .checked_add(bytes.u16()?)
                    .ok_or_else(|| anyhow!("a run passes the end of its container"))?;
                for row in start..=end {
                    set(words, row);
                }
            }
        } else if rows > MAX_LIST_ROWS {
            for (word, stored) in words.iter_mut().zip(bytes.take(BLOCK_BYTES)?.chunks(8)) {
                *word |= u64::from_le_bytes(stored.try_into()?);
            }
        } else {
            for _ in 0..rows {
                set(words, bytes.u16()?);
            }
        }
    }
    Ok(())
}

fn set(words: &mut Words, row: u16) {
    if let Some(word) = words.get_mut(usize::from(row >> 6)) {
        *word |= 1 << (row & 63);
    }
}

/// The rows of one data file that were deleted. The other rows are "live", and
/// numbered from 0 without the deleted ones.
#[derive(Debug)]
pub(crate) struct DeletedRows {
    /// In row order.
    blocks: Vec<Block>,
    len: u64,
}

#[derive(Debug)]
struct Block {
    first_row: u64,
    /// Deleted rows in the blocks before this one.
    before: u64,
    /// One bit per row, set when it is deleted.
    words: Words,
}

impl DeletedRows {
    fn new(blocks: BTreeMap<u64, Words>) -> Self {
        let mut len = 0;
        let blocks = blocks
            .into_iter()
            .map(|(block, words)| {
                let before = len;
                len += words
                    .iter()
                    .map(|word| u64::from(word.count_ones()))
                    .sum::<u64>();
                Block {
                    first_row: block * BLOCK_ROWS,
                    before,
                    words,
                }
            })
            .collect();
        Self { blocks, len }
    }

    /// How many rows are deleted.
    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// The deleted rows before `row`.
    pub(crate) fn before(&self, row: u64) -> u64 {
        let next = self.blocks.partition_point(|block| block.first_row <= row);
        let Some(block) = next.checked_sub(1).and_then(|at| self.blocks.get(at)) else {
            return 0;
        };
        let mut left = row - block.first_row;
        let mut count = block.before;
        for word in block.words.iter() {
            if left == 0 {
                break;
            }
            let bits = left.min(64);
            let mask = u64::MAX >> (64 - bits);
            count += u64::from((word & mask).count_ones());
            left -= bits;
        }
        count
    }

    /// The file's row that is live row `live`.
    pub(crate) fn file_row(&self, live: u64) -> u64 {
        let next = self
            .blocks
            .partition_point(|block| block.first_row - block.before <= live);
        let Some(block) = next.checked_sub(1).and_then(|at| self.blocks.get(at)) else {
            return live;
        };
        // Live rows to pass from the block's start.
        let mut left = live - (block.first_row - block.before);
        let mut row = block.first_row;
        for word in block.words.iter() {
            let live_here = u64::from(word.count_zeros());
            if left < live_here {
                let mut rows = !word;
                for _ in 0..left {
                    rows &= rows - 1;
                }
                return row + u64::from(rows.trailing_zeros());
            }
            left -= live_here;
            row += 64;
        }
        row + left
    }

    /// The deleted rows within `range`, in order.
    pub(crate) fn within(&self, range: Range<u64>) -> impl Iterator<Item = u64> + '_ {
        let first = self
            .blocks
            .partition_point(|block| block.first_row + BLOCK_ROWS <= range.start);
        self.blocks
            .iter()
            .skip(first)
            .take_while({
                let end = range.end;
                move |block| block.first_row < end
            })
            .flat_map(|block| {
                (block.first_row..)
                    .step_by(64)
                    .zip(block.words.iter().copied())
            })
            .skip_while({
                let start = range.start;
                move |(row, _)| row + 64 <= start
            })
            .flat_map(|(row, mut word)| {
                std::iter::from_fn(move || {
                    let bit = (word != 0).then(|| word.trailing_zeros())?;
                    word &= word - 1;
                    Some(row + u64::from(bit))
                })
            })
            .filter(move |row| range.contains(row))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::json;

    use super::*;

    /// A vector of `rows` (in order) as Delta writes it, with list containers.
    pub(crate) fn encode(rows: &[u64]) -> Vec<u8> {
        let mut bitmaps: BTreeMap<u32, BTreeMap<u16, Vec<u16>>> = BTreeMap::new();
        for row in rows {
            bitmaps
                .entry(u32::try_from(row >> 32).unwrap())
                .or_default()
                .entry(u16::try_from((row >> 16) & 0xffff).unwrap())
                .or_default()
                .push(u16::try_from(row & 0xffff).unwrap());
        }
        let mut bytes = MAGIC.to_le_bytes().to_vec();
        bytes.extend((bitmaps.len() as u64).to_le_bytes());
        for (high, containers) in bitmaps {
            bytes.extend(high.to_le_bytes());
            bytes.extend(COOKIE.to_le_bytes());
            bytes.extend(u32::try_from(containers.len()).unwrap().to_le_bytes());
            for (key, rows) in &containers {
                assert!(rows.len() <= MAX_LIST_ROWS);
                bytes.extend(key.to_le_bytes());
                bytes.extend(u16::try_from(rows.len() - 1).unwrap().to_le_bytes());
            }
            let mut offset = 8 + 8 * containers.len();
            for rows in containers.values() {
                bytes.extend(u32::try_from(offset).unwrap().to_le_bytes());
                offset += 2 * rows.len();
            }
            for row in containers.values().flatten() {
                bytes.extend(row.to_le_bytes());
            }
        }
        bytes
    }

    /// A `.bin` file holding one vector, which starts at byte 1.
    pub(crate) fn stored(vector: &[u8]) -> Vec<u8> {
        let mut bytes = vec![1];
        bytes.extend(u32::try_from(vector.len()).unwrap().to_be_bytes());
        bytes.extend(vector);
        bytes.extend(crc32fast::hash(vector).to_be_bytes());
        bytes
    }

    fn all(rows: &DeletedRows) -> Vec<u64> {
        rows.within(0..u64::MAX).collect()
    }

    fn decoded(bytes: &[u8]) -> Result<Vec<u64>> {
        decode(bytes, &mut { MAX_DELETED_ROWS_BYTES }).map(|rows| all(&rows))
    }

    /// Examples PAVI did not write: an inline vector from the tests of
    /// delta-kernel-rs, and the file name in the Delta protocol. The protocol's own
    /// inline example is in an older format that those readers refuse too.
    #[test]
    fn reads_vectors_others_wrote() {
        let inline = |size: usize, text: &str| {
            let vector = json!({"storageType": "i", "sizeInBytes": size, "cardinality": 6,
                "pathOrInlineDv": text});
            DeletionVector::parse(&vector).unwrap()
        };
        let older = inline(40, "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L");
        let error = older.read(Path::new("unused"), &mut { MAX_DELETED_ROWS_BYTES });
        assert!(error.unwrap_err().to_string().contains("unknown format"));

        let vector = inline(
            44,
            "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
        );
        let mut left = MAX_DELETED_ROWS_BYTES;
        let rows = vector.read(Path::new("unused"), &mut left).unwrap();
        assert_eq!(all(&rows), [3, 4, 7, 11, 18, 29]);
        assert_eq!(left, MAX_DELETED_ROWS_BYTES - BLOCK_BYTES);

        assert_eq!(
            file_name("ab^-aqEH.-t@S}K{vb[*k^").unwrap(),
            "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
    }

    /// The file and log entry Databricks wrote for `DELETE … WHERE value IN (0, 9)`
    /// (`table-with-dv-small` in the tests of delta-kernel-rs).
    #[test]
    fn reads_a_file_databricks_wrote() {
        let file = [
            0x01, 0x00, 0x00, 0x00, 0x24, 0xd1, 0xd3, 0x39, 0x64, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x3a, 0x30, 0x00, 0x00, 0x01, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x01, 0x00, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, 0x2a,
            0x67, 0x18, 0x46,
        ];
        let directory = tempfile::TempDir::new().unwrap();
        let name = "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin";
        std::fs::write(directory.path().join(name), file).unwrap();
        let vector = json!({"storageType": "u", "pathOrInlineDv": "vBn[lx{q8@P<9BNH/isA",
            "offset": 1, "sizeInBytes": 36, "cardinality": 2});
        let vector = DeletionVector::parse(&vector).unwrap();
        let rows = vector.read(directory.path(), &mut { MAX_DELETED_ROWS_BYTES });
        assert_eq!(all(&rows.unwrap()), [0, 9]);
    }

    #[test]
    fn reads_every_kind_of_container() {
        // Two bitmaps: the second starts at row 2^32.
        let far = [5, 70_000, (1 << 32) + 9];
        assert_eq!(decoded(&encode(&far)).unwrap(), far);

        // A run container (rows 10 to 12 and 20) beside a list (65,536 + 7), then a
        // bitmap container of the first 5,000 rows of the block.
        let mut bytes = MAGIC.to_le_bytes().to_vec();
        bytes.extend(1_u64.to_le_bytes());
        bytes.extend(0_u32.to_le_bytes());
        bytes.extend((RUN_COOKIE | (2 << 16)).to_le_bytes());
        bytes.push(0b001);
        for value in [0_u16, 3, 1, 0, 2, 4_999, 2, 10, 2, 20, 0, 7] {
            bytes.extend(value.to_le_bytes());
        }
        for word in 0..BLOCK_WORDS as u64 {
            let value = match word {
                0..78 => u64::MAX,
                78 => 0xff,
                _ => 0,
            };
            bytes.extend(value.to_le_bytes());
        }
        let expected = [10, 11, 12, 20, 65_543]
            .into_iter()
            .chain(131_072..136_072)
            .collect::<Vec<_>>();
        assert_eq!(decoded(&bytes).unwrap(), expected);
        // Cut short anywhere, it is refused.
        for length in (0..bytes.len()).step_by(7) {
            assert!(decoded(&bytes[..length]).is_err(), "{length}");
        }
    }

    #[test]
    fn numbers_live_rows_around_the_deleted_ones() {
        // Deleted rows at block and word edges, with whole blocks untouched between.
        let deleted = [0, 1, 63, 64, 65_535, 65_536, 200_000, 200_001, 400_000];
        let mut left = MAX_DELETED_ROWS_BYTES;
        let rows = decode(&encode(&deleted), &mut left).unwrap();
        assert_eq!(rows.len(), deleted.len() as u64);
        let live = (0..460_000_u64)
            .filter(|row| !deleted.contains(row))
            .collect::<Vec<_>>();
        for (number, row) in live.iter().enumerate() {
            assert_eq!(rows.file_row(number as u64), *row);
            assert_eq!(rows.before(*row), row - number as u64);
        }
        assert_eq!(
            rows.within(63..200_001).collect::<Vec<_>>(),
            deleted[2..7].to_vec()
        );
        assert_eq!(rows.within(65_537..200_000).count(), 0);
    }

    #[test]
    fn refuses_damaged_vectors() {
        let directory = tempfile::TempDir::new().unwrap();
        let name = file_name("ab^-aqEH.-t@S}K{vb[*k^").unwrap();
        let path = directory.path().join(&name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let good = stored(&encode(&[3, 4]));
        let read = |bytes: &[u8], size: usize, rows: u64, left: usize| {
            std::fs::write(&path, bytes).unwrap();
            let vector = json!({"storageType": "u", "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
                "offset": 1, "sizeInBytes": size, "cardinality": rows});
            let vector = DeletionVector::parse(&vector).unwrap();
            vector
                .read(directory.path(), &mut { left })
                .map(|rows| all(&rows))
                .map_err(|error| format!("{error:#}"))
        };
        let size = good.len() - 9;
        let room = MAX_DELETED_ROWS_BYTES;
        assert_eq!(read(&good, size, 2, room), Ok(vec![3, 4]));
        let error = |bytes: &[u8], size, rows, left| read(bytes, size, rows, left).unwrap_err();
        assert!(error(&good, size + 1, 2, room).contains("the log says"));
        assert!(error(&good, size, 3, room).contains("deletes 2 rows, but the log says 3"));
        assert!(error(&good, size, 2, 100).contains("256 MB"));
        assert!(error(&good[..good.len() - 6], size, 2, room).contains("ends early"));
        let mut damaged = good.clone();
        damaged[size] ^= 1;
        assert!(error(&damaged, size, 2, room).contains("checksum"));
        damaged[0] = 2;
        assert!(error(&damaged, size, 2, room).contains("version 2"));

        let parse = |kind: &str, place: &str, size: u64| {
            let vector = json!({"storageType": kind, "pathOrInlineDv": place,
                "sizeInBytes": size, "cardinality": 1});
            format!("{:#}", DeletionVector::parse(&vector).unwrap_err())
        };
        assert!(parse("p", "s3://other/x.bin", 1).contains("shallow clone"));
        assert!(parse("u", "..^-aqEH.-t@S}K{vb[*k^", 1).contains("not a path inside"));
        assert!(parse("u", "short", 1).contains("not valid"));
        assert!(parse("x", "", 1).contains("unknown way"));
        assert!(parse("i", "", 1 << 40).contains("larger than 256 MB"));
        assert!(base85("\"\"\"\"\"").is_err());
        assert!(base85("#####").is_err(), "past 32 bits");
    }
}
