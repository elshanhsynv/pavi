//! Delta Lake tables: a folder of Parquet files with a log, `_delta_log`, that
//! says which of them the table holds now (ADR 0038).
//!
//! Rewriting or deleting rows leaves the old files in the folder until a vacuum,
//! so reading every file would show rows the table no longer has. The log is
//! read instead: the newest complete checkpoint (the state at one version), then
//! every commit after it. A table using a feature that changes what its files
//! mean, and that PAVI doesn't know, is refused rather than shown wrong.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::Read,
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, anyhow, bail};
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use serde_json::Value;

use crate::{
    Projection,
    change::FolderStamp,
    dataset::{
        FoundFile, MAX_DATASET_FILES, MAX_FOLDER_ENTRIES, PartitionColumn, constant_array,
        parse_partition, percent_decode,
    },
    page::PAGE_LEN,
    source::{Cancelled, ParquetSource},
};

/// The folder that makes a folder a Delta table.
pub(crate) const LOG_FOLDER: &str = "_delta_log";
/// Text read from a table's log: its commits, and the parts of its checkpoint
/// that PAVI uses.
pub const MAX_DELTA_LOG_BYTES: u64 = 256 * 1024 * 1024;
/// Newest reader version of the Delta protocol: above it, the table was written
/// for rules that did not exist when this was written.
const MAX_READER_VERSION: i64 = 3;
/// Nested levels of a column type in the log.
const MAX_TYPE_DEPTH: usize = 32;

/// A table's current state, from its log.
#[derive(Debug)]
pub(crate) struct DeltaTable {
    pub(crate) version: u64,
    /// The files the table holds now, in path order.
    pub(crate) files: Vec<FoundFile>,
    pub(crate) partition_columns: Vec<PartitionColumn>,
    /// The table's columns other than its partition columns, in its order.
    pub(crate) columns: Vec<Field>,
    /// The log folder's time from just before it was listed: a commit changes it.
    pub(crate) log: FolderStamp,
}

/// The Delta table that `folder` is a `key=value` partition folder of, if any.
pub(crate) fn table_above(folder: &Path) -> Option<PathBuf> {
    let folder = std::path::absolute(folder).ok()?;
    let mut current = folder.as_path();
    while current
        .file_name()
        .is_some_and(|name| parse_partition(&name.to_string_lossy()).is_some())
    {
        current = current.parent()?;
        if current.join(LOG_FOLDER).is_dir() {
            return Some(current.to_path_buf());
        }
    }
    None
}

/// Reads the log of the table in `root`.
pub(crate) fn read_table(root: &Path, cancelled: &dyn Fn() -> bool) -> Result<DeltaTable> {
    read_log(root, cancelled).with_context(|| format!("read the Delta table {}", root.display()))
}

fn read_log(root: &Path, cancelled: &dyn Fn() -> bool) -> Result<DeltaTable> {
    let folder = root.join(LOG_FOLDER);
    let stamp = FolderStamp::of(&folder);
    let listing = LogListing::read(&folder)?;
    let checkpoint = listing.newest_checkpoint();
    let first_commit = checkpoint
        .as_ref()
        .map_or(0, |(version, _)| version.saturating_add(1));
    let mut state = State::new();
    let mut version = None;
    if let Some((at, files)) = checkpoint {
        for file in files {
            state.read_checkpoint_file(&file, cancelled)?;
        }
        // Sidecars hold the file list of a "V2" checkpoint.
        for name in std::mem::take(&mut state.sidecars) {
            let name = relative_path(&name)?;
            state.read_checkpoint_file(&folder.join("_sidecars").join(name), cancelled)?;
        }
        version = Some(at);
    }
    let mut expected = first_commit;
    for (&at, path) in listing.commits.range(first_commit..) {
        if cancelled() {
            return Err(Cancelled.into());
        }
        if at != expected {
            bail!(
                "its log is incomplete: version {expected} is missing, and no checkpoint covers it"
            );
        }
        state.read_json_file(path)?;
        version = Some(at);
        expected = at.saturating_add(1);
    }
    let version = version.ok_or_else(|| anyhow!("its log holds no versions"))?;
    state.finish(root, version, stamp)
}

/// The log's files that matter, by version.
#[derive(Default)]
struct LogListing {
    commits: BTreeMap<u64, PathBuf>,
    /// Checkpoints in one file (classic, or "V2" with a UUID in the name).
    checkpoints: BTreeMap<u64, PathBuf>,
    /// Checkpoints in parts: by version and number of parts, each part found.
    parts: BTreeMap<(u64, u64), BTreeMap<u64, PathBuf>>,
}

impl LogListing {
    fn read(folder: &Path) -> Result<Self> {
        let mut listing = Self::default();
        let entries = std::fs::read_dir(folder)
            .with_context(|| format!("list folder {}", folder.display()))?;
        for (index, entry) in entries.enumerate() {
            if index >= MAX_FOLDER_ENTRIES {
                bail!("its log holds more than {MAX_FOLDER_ENTRIES} files");
            }
            let path = entry
                .with_context(|| format!("list folder {}", folder.display()))?
                .path();
            if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
                let name = name.to_owned();
                listing.add(&name, path);
            }
        }
        Ok(listing)
    }

    /// Files it doesn't know (`.crc`, `_last_checkpoint`, compacted commits) only
    /// repeat what the commits and checkpoints say.
    fn add(&mut self, name: &str, path: PathBuf) {
        let parts = name.split('.').collect::<Vec<_>>();
        let Some(version) = parts.first().and_then(|digits| number(digits, 20)) else {
            return;
        };
        match parts.as_slice() {
            [_, "json"] => {
                self.commits.insert(version, path);
            }
            [_, "checkpoint", "parquet"] | [_, "checkpoint", _, "parquet" | "json"] => {
                self.checkpoints.insert(version, path);
            }
            [_, "checkpoint", part, count, "parquet"] => {
                if let (Some(part), Some(count)) = (number(part, 10), number(count, 10)) {
                    self.parts
                        .entry((version, count))
                        .or_default()
                        .insert(part, path);
                }
            }
            _ => {}
        }
    }

    /// The newest version with a whole checkpoint, and its files. One in parts
    /// may have been interrupted, leaving only some of them.
    fn newest_checkpoint(&self) -> Option<(u64, Vec<PathBuf>)> {
        let single = self
            .checkpoints
            .last_key_value()
            .map(|(version, path)| (*version, vec![path.clone()]));
        let parted = self
            .parts
            .iter()
            .rev()
            .find(|((_, count), found)| {
                u64::try_from(found.len()).is_ok_and(|found| found == *count)
                    && found.keys().copied().eq(1..=*count)
            })
            .map(|((version, _), found)| (*version, found.values().cloned().collect()));
        match (single, parted) {
            (Some(single), Some(parted)) if parted.0 > single.0 => Some(parted),
            (None, parted) => parted,
            (single, _) => single,
        }
    }
}

/// A number written with exactly `digits` digits, as in the log's file names.
fn number(text: &str, digits: usize) -> Option<u64> {
    (text.len() == digits && text.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten()
}

/// A data file in the table, by its path and its deletion vector: deleting rows
/// with one removes the file without it and adds the file with it.
type FileKey = (String, Option<String>);

struct State {
    files: HashMap<FileKey, HashMap<String, Option<String>>>,
    protocol: Option<Value>,
    table: Option<Value>,
    sidecars: Vec<String>,
    /// What is left of [`MAX_DELTA_LOG_BYTES`].
    bytes_left: u64,
}

impl State {
    fn new() -> Self {
        Self {
            files: HashMap::new(),
            protocol: None,
            table: None,
            sidecars: Vec::new(),
            bytes_left: MAX_DELTA_LOG_BYTES,
        }
    }

    fn spend(&mut self, bytes: usize) -> Result<()> {
        self.bytes_left = u64::try_from(bytes)
            .ok()
            .and_then(|bytes| self.bytes_left.checked_sub(bytes))
            .ok_or_else(|| {
                anyhow!(
                    "its log is larger than {} MB",
                    MAX_DELTA_LOG_BYTES / (1024 * 1024)
                )
            })?;
        Ok(())
    }

    fn read_checkpoint_file(&mut self, path: &Path, cancelled: &dyn Fn() -> bool) -> Result<()> {
        if cancelled() {
            return Err(Cancelled.into());
        }
        let json = path
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("json"));
        if json {
            return self.read_json_file(path);
        }
        self.read_checkpoint_parquet(path, cancelled)
            .with_context(|| format!("read the checkpoint {}", path.display()))
    }

    /// Reads one action per line.
    fn read_json_file(&mut self, path: &Path) -> Result<()> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .with_context(|| format!("open {}", path.display()))?
            // One byte more than allowed, so a longer file is noticed.
            .take(self.bytes_left.saturating_add(1))
            .read_to_end(&mut bytes)
            .with_context(|| format!("read {}", path.display()))?;
        self.spend(bytes.len())?;
        self.read_lines(&bytes)
            .with_context(|| format!("read {}", path.display()))
    }

    fn read_lines(&mut self, bytes: &[u8]) -> Result<()> {
        for (index, line) in bytes.split(|byte| *byte == b'\n').enumerate() {
            if line.trim_ascii().is_empty() {
                continue;
            }
            let action = serde_json::from_slice::<Value>(line)
                .map_err(anyhow::Error::from)
                .and_then(|action| self.apply(action));
            action.with_context(|| format!("line {}", index + 1))?;
        }
        Ok(())
    }

    /// A checkpoint is a Parquet file with a struct column per kind of action. Its
    /// rows are written as the JSON lines a commit has, so both are read one way.
    fn read_checkpoint_parquet(&mut self, path: &Path, cancelled: &dyn Fn() -> bool) -> Result<()> {
        // `remove` only lists files for a later vacuum: they are not in `add`.
        const ACTIONS: &[(&str, &[&str])] = &[
            ("add", &["path", "partitionValues", "deletionVector"]),
            ("protocol", &["minReaderVersion", "readerFeatures"]),
            (
                "metaData",
                &["schemaString", "partitionColumns", "configuration"],
            ),
            ("sidecar", &["path"]),
        ];
        let source = ParquetSource::open(path)?;
        let schema = source.schema();
        let (columns, fields): (Vec<_>, Vec<_>) = ACTIONS
            .iter()
            .filter_map(|(name, fields)| Some((schema.index_of(name).ok()?, *fields)))
            .unzip();
        if columns.is_empty() {
            bail!("it holds none of the actions a checkpoint has");
        }
        let projection = Projection::columns(columns, source.column_count())?;
        let mut cursor = source.scan_cursor(None, 0, &projection)?;
        let mut rows_left = source.row_count();
        while rows_left > 0 {
            let window = cursor.next_window(&source, PAGE_LEN, &|_| cancelled())?;
            let batch = window.batch;
            let rows = u64::try_from(batch.num_rows())?;
            if rows == 0 {
                bail!("it ends before its last row");
            }
            rows_left = rows_left.saturating_sub(rows);
            let picked = batch
                .schema()
                .fields()
                .iter()
                .zip(batch.columns())
                .zip(&fields)
                .map(|((field, column), fields)| Ok((field.name().clone(), pick(column, fields)?)))
                .collect::<Result<Vec<_>>>()?;
            let mut lines = arrow_json::LineDelimitedWriter::new(Vec::new());
            lines.write(&RecordBatch::try_from_iter_with_nullable(
                picked
                    .into_iter()
                    .map(|(name, column)| (name, column, true)),
            )?)?;
            lines.finish()?;
            let lines = lines.into_inner();
            self.spend(lines.len())?;
            self.read_lines(&lines)?;
        }
        Ok(())
    }

    fn apply(&mut self, mut action: Value) -> Result<()> {
        if let Some(add) = action.get("add").filter(|add| !add.is_null()) {
            let values = match add.get("partitionValues") {
                None | Some(Value::Null) => HashMap::new(),
                Some(Value::Object(values)) => values
                    .iter()
                    .map(|(name, value)| {
                        let value = match value {
                            Value::Null => None,
                            Value::String(text) => (!text.is_empty()).then(|| text.clone()),
                            _ => bail!("the partition value of {name} is not text"),
                        };
                        Ok((name.clone(), value))
                    })
                    .collect::<Result<_>>()?,
                Some(_) => bail!("partitionValues is not an object"),
            };
            self.files.insert(file_key(add)?, values);
        }
        if let Some(remove) = action.get("remove").filter(|remove| !remove.is_null()) {
            self.files.remove(&file_key(remove)?);
        }
        if let Some(sidecar) = action.get("sidecar").filter(|sidecar| !sidecar.is_null()) {
            self.sidecars.push(text(sidecar, "path")?.to_owned());
        }
        for (name, slot) in [
            ("protocol", &mut self.protocol),
            ("metaData", &mut self.table),
        ] {
            if let Some(found) = action.get_mut(name).filter(|found| !found.is_null()) {
                *slot = Some(found.take());
            }
        }
        Ok(())
    }

    fn finish(self, root: &Path, version: u64, log: FolderStamp) -> Result<DeltaTable> {
        let table = self
            .table
            .ok_or_else(|| anyhow!("its log doesn't describe the table (no metaData action)"))?;
        check_protocol(self.protocol.as_ref(), &table)?;
        let with_deletions = self.files.keys().filter(|(_, deleted)| deleted.is_some());
        let with_deletions = with_deletions.count();
        if with_deletions > 0 {
            bail!(
                "{with_deletions} of its files have rows deleted through deletion vectors, which \
                 PAVI can't read yet; rewrite those files (REORG TABLE … APPLY (PURGE)) to open it"
            );
        }
        if self.files.is_empty() {
            bail!("the table is empty: version {version} holds no data files");
        }
        if self.files.len() > MAX_DATASET_FILES {
            bail!(
                "the table holds {} data files; PAVI opens at most {MAX_DATASET_FILES} as one table",
                self.files.len()
            );
        }

        let schema = text(&table, "schemaString")?;
        let schema = serde_json::from_str::<Value>(schema).context("read the table's schema")?;
        let schema = struct_fields(&schema, 0).context("read the table's schema")?;
        let names = match table.get("partitionColumns") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(names)) => names
                .iter()
                .map(|name| name.as_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| anyhow!("a partition column's name is not text"))?,
            Some(_) => bail!("partitionColumns is not a list"),
        };
        let partition_columns = names
            .iter()
            .map(|name| {
                let field = schema
                    .iter()
                    .find(|field| field.name() == name)
                    .ok_or_else(|| anyhow!("its schema has no partition column {name}"))?;
                Ok(PartitionColumn {
                    name: name.clone(),
                    data_type: partition_type(field.data_type()),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let columns = schema
            .iter()
            .filter(|field| !names.contains(field.name()))
            .map(|field| field.as_ref().clone())
            .collect();

        let mut files = self
            .files
            .into_iter()
            .map(|((path, _), mut values)| {
                let partitions = partition_columns
                    .iter()
                    .map(|column| {
                        let value = values.remove(&column.name).flatten();
                        // A value that isn't of its column's type fails here, not
                        // in the middle of a read.
                        constant_array(&column.data_type, value.as_deref(), 1).with_context(
                            || format!("read the partition value of {} for {path}", column.name),
                        )?;
                        Ok((column.name.clone(), value))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(FoundFile {
                    path: root.join(relative_path(&path)?),
                    partitions,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        files.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(DeltaTable {
            version,
            files,
            partition_columns,
            columns,
            log,
        })
    }
}

/// The struct `column` with only the fields called `names`, in that order.
fn pick(column: &ArrayRef, names: &[&str]) -> Result<ArrayRef> {
    let column = column
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| anyhow!("an action is stored as {}", column.data_type()))?;
    let (fields, arrays): (Vec<_>, Vec<_>) = names
        .iter()
        .filter_map(|name| {
            let (index, field) = column.fields().find(name)?;
            Some((field.clone(), column.columns().get(index)?.clone()))
        })
        .unzip();
    if fields.is_empty() {
        bail!("an action has none of the fields {}", names.join(", "));
    }
    Ok(std::sync::Arc::new(StructArray::try_new(
        Fields::from(fields),
        arrays,
        column.nulls().cloned(),
    )?))
}

fn text<'a>(action: &'a Value, name: &str) -> Result<&'a str> {
    action
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("an action has no {name}"))
}

fn file_key(action: &Value) -> Result<FileKey> {
    let path = percent_decode(text(action, "path")?);
    let deleted = action
        .get("deletionVector")
        .filter(|vector| !vector.is_null())
        .map(|vector| {
            let offset = vector.get("offset").and_then(Value::as_i64).unwrap_or(0);
            Ok::<_, anyhow::Error>(format!(
                "{}{}@{offset}",
                text(vector, "storageType")?,
                text(vector, "pathOrInlineDv")?
            ))
        })
        .transpose()?;
    Ok((path, deleted))
}

/// A path the log gives, checked to stay below the folder it is relative to: a
/// log must not make PAVI read other files, or reach out to a network share.
fn relative_path(path: &str) -> Result<PathBuf> {
    if path.contains("://") || path.starts_with("file:") {
        bail!(
            "its file {} is outside the table's folder (a shallow clone), which PAVI can't read yet",
            crate::remote::redact(path)
        );
    }
    let relative = PathBuf::from(path);
    let inside = relative
        .components()
        .all(|part| matches!(part, Component::Normal(_) | Component::CurDir));
    if !inside || path.is_empty() {
        bail!("its file {path:?} is not a path inside the table's folder");
    }
    Ok(relative)
}

/// Refuses a table whose files can't be read as they are.
fn check_protocol(protocol: Option<&Value>, table: &Value) -> Result<()> {
    // Deletion vectors are looked for in the files: the feature can be on, and
    // usually is, with none written.
    const KNOWN: &[&str] = &[
        "columnMapping",
        "deletionVectors",
        "timestampNtz",
        "typeWidening",
        "typeWidening-preview",
        "v2Checkpoint",
        "vacuumProtocolCheck",
    ];
    let protocol = protocol.ok_or_else(|| anyhow!("its log doesn't say which protocol it uses"))?;
    let version = protocol
        .get("minReaderVersion")
        .and_then(Value::as_i64)
        .ok_or_else(|| anyhow!("its log doesn't say which protocol it uses"))?;
    if version > MAX_READER_VERSION {
        bail!(
            "it needs a reader of Delta protocol version {version}; PAVI reads up to \
             {MAX_READER_VERSION}"
        );
    }
    let features = protocol
        .get("readerFeatures")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|feature| feature.as_str().unwrap_or("(unnamed)"));
    let unknown = features
        .filter(|feature| !KNOWN.contains(feature))
        .collect::<HashSet<_>>();
    if !unknown.is_empty() {
        let mut unknown = unknown.into_iter().collect::<Vec<_>>();
        unknown.sort_unstable();
        bail!(
            "it uses Delta features PAVI doesn't know: {}",
            unknown.join(", ")
        );
    }
    let mapping = table
        .get("configuration")
        .and_then(|configuration| configuration.get("delta.columnMapping.mode"))
        .and_then(Value::as_str)
        .unwrap_or("none");
    if !mapping.eq_ignore_ascii_case("none") {
        bail!(
            "it uses column mapping (its files store columns under other names), which PAVI can't \
             read yet"
        );
    }
    Ok(())
}

/// The fields of a struct type as Delta writes it in JSON.
fn struct_fields(schema: &Value, depth: usize) -> Result<Fields> {
    schema
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("a struct has no fields"))?
        .iter()
        .map(|field| {
            let name = text(field, "name")?;
            let data_type = field
                .get("type")
                .ok_or_else(|| anyhow!("column {name} has no type"))?;
            let data_type =
                arrow_type(data_type, depth + 1).with_context(|| format!("column {name}"))?;
            Ok(Field::new(name, data_type, true))
        })
        .collect::<Result<Vec<_>>>()
        .map(Fields::from)
}

/// The Arrow type that holds a Delta type. Only a column no file has yet, and a
/// partition column, are typed from the log; the files know their own types.
fn arrow_type(data_type: &Value, depth: usize) -> Result<DataType> {
    if depth > MAX_TYPE_DEPTH {
        bail!("its type is more than {MAX_TYPE_DEPTH} levels deep");
    }
    if let Some(name) = data_type.as_str() {
        return primitive_type(name).ok_or_else(|| anyhow!("unknown type {name}"));
    }
    let nested = |name: &str| {
        let inner = data_type
            .get(name)
            .ok_or_else(|| anyhow!("its type has no {name}"))?;
        arrow_type(inner, depth + 1)
    };
    Ok(match text(data_type, "type")? {
        "struct" => DataType::Struct(struct_fields(data_type, depth)?),
        "array" => DataType::new_list(nested("elementType")?, true),
        "map" => {
            let entries = Fields::from(vec![
                Field::new("key", nested("keyType")?, false),
                Field::new("value", nested("valueType")?, true),
            ]);
            let entries = Field::new("key_value", DataType::Struct(entries), false);
            DataType::Map(std::sync::Arc::new(entries), false)
        }
        other => bail!("unknown type {other}"),
    })
}

fn primitive_type(name: &str) -> Option<DataType> {
    Some(match name {
        "string" => DataType::Utf8,
        "long" => DataType::Int64,
        "integer" => DataType::Int32,
        "short" => DataType::Int16,
        "byte" => DataType::Int8,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "boolean" => DataType::Boolean,
        "binary" => DataType::Binary,
        "date" => DataType::Date32,
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "timestamp_ntz" => DataType::Timestamp(TimeUnit::Microsecond, None),
        // `decimal(precision,scale)`.
        _ => {
            let (precision, scale) = name
                .strip_prefix("decimal(")?
                .strip_suffix(')')?
                .split_once(',')?;
            let precision = precision.trim().parse::<u8>().ok()?;
            let scale = scale.trim().parse::<i8>().ok()?;
            let fits = (1..=38).contains(&precision)
                && u8::try_from(scale).is_ok_and(|scale| scale <= precision);
            fits.then_some(DataType::Decimal128(precision, scale))?
        }
    })
}

/// The type a partition column is read as: whole numbers as `Int64`, as for
/// `key=value` folders, and bytes as the text the log gives them in.
fn partition_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Int8 | DataType::Int16 | DataType::Int32 => DataType::Int64,
        DataType::Float32 => DataType::Float64,
        DataType::Boolean
        | DataType::Int64
        | DataType::Float64
        | DataType::Date32
        | DataType::Timestamp(..)
        | DataType::Decimal128(..) => data_type.clone(),
        _ => DataType::Utf8,
    }
}

#[cfg(test)]
mod tests {
    use std::{fs::File, sync::Arc};

    use arrow_array::Int32Array;
    use arrow_schema::Schema;
    use parquet::arrow::ArrowWriter;
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;
    use crate::FilterExpr;

    const PROTOCOL: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;

    /// A table with columns `id`, `day` (its partition) and `note`, which no file has.
    fn metadata(configuration: Value) -> String {
        let field = |name: &str, data_type: Value| json!({"name": name, "type": data_type, "nullable": true, "metadata": {}});
        let schema = json!({"type": "struct", "fields": [
            field("note", json!({"type": "array", "elementType": "decimal(10,2)", "containsNull": true})),
            field("day", json!("date")),
            field("id", json!("integer")),
        ]});
        json!({"metaData": {
            "id": "t", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(),
            "partitionColumns": ["day"], "configuration": configuration,
        }})
        .to_string()
    }

    fn add(path: &str, day: Option<&str>) -> String {
        json!({"add": {"path": path, "partitionValues": {"day": day}, "size": 1,
            "modificationTime": 0, "dataChange": true, "stats": "{\"numRecords\":1}"}})
        .to_string()
    }

    fn remove(path: &str) -> String {
        json!({"remove": {"path": path, "dataChange": true}}).to_string()
    }

    fn log_file(root: &Path, name: &str) -> PathBuf {
        let path = root.join(LOG_FOLDER).join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        path
    }

    fn commit(root: &Path, version: u64, actions: &[String]) {
        let path = log_file(root, &format!("{version:020}.json"));
        std::fs::write(path, actions.join("\n")).unwrap();
    }

    /// Writes actions as the Parquet file a checkpoint is.
    fn checkpoint(root: &Path, name: &str, actions: &[String]) {
        let text = |name: &str| Field::new(name, DataType::Utf8, true);
        let map = |name: &str| {
            let entries = vec![Field::new("key", DataType::Utf8, false), text("value")];
            let entries = Field::new("key_value", DataType::Struct(entries.into()), false);
            Field::new(name, DataType::Map(Arc::new(entries), false), true)
        };
        let list = |name: &str| Field::new(name, DataType::new_list(DataType::Utf8, true), true);
        let action = |name: &str, fields: Vec<Field>| {
            Field::new(name, DataType::Struct(fields.into()), true)
        };
        let schema = Arc::new(Schema::new(vec![
            action("txn", vec![text("appId")]),
            action(
                "add",
                vec![text("path"), map("partitionValues"), text("stats")],
            ),
            action("remove", vec![text("path")]),
            action(
                "metaData",
                vec![
                    text("id"),
                    text("schemaString"),
                    list("partitionColumns"),
                    map("configuration"),
                ],
            ),
            action(
                "protocol",
                vec![
                    Field::new("minReaderVersion", DataType::Int32, true),
                    list("readerFeatures"),
                ],
            ),
            action("sidecar", vec![text("path")]),
        ]));
        let lines = actions.join("\n");
        let mut reader = arrow_json::ReaderBuilder::new(schema.clone())
            .build(lines.as_bytes())
            .unwrap();
        let file = File::create(log_file(root, name)).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&reader.next().unwrap().unwrap()).unwrap();
        writer.close().unwrap();
    }

    fn data(root: &Path, path: &str, ids: &[i32]) {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let ids = Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn rows(source: &ParquetSource, filter: &str) -> Vec<String> {
        let all = Projection::all(source.column_count());
        let batch = source
            .read_filtered_window(&FilterExpr::parse(filter).unwrap(), 0, 100, &all)
            .unwrap();
        let cell = |row: usize, column: usize| {
            crate::value::scalar_text(batch.column(column).as_ref(), row)
                .unwrap()
                .unwrap_or_else(|| "null".into())
        };
        (0..batch.num_rows())
            .map(|row| format!("{} {}", cell(row, 1), cell(row, 2)))
            .collect()
    }

    fn error(root: &Path) -> String {
        let opened = ParquetSource::open(root).map(|source| source.row_count());
        format!("{:#}", opened.unwrap_err())
    }

    /// Two partitions, then the first one's file rewritten: `old` stays on disk.
    fn table() -> TempDir {
        let directory = TempDir::new().unwrap();
        let root = directory.path();
        data(root, "day=2024-01-01/old.parquet", &[1, 2, 3]);
        data(root, "day=2024-01-02/a b.parquet", &[4]);
        data(root, "day=2024-01-01/new.parquet", &[1, 3]);
        commit(
            root,
            0,
            &[
                PROTOCOL.into(),
                metadata(json!({})),
                add("day=2024-01-01/old.parquet", Some("2024-01-01")),
                add("day=2024-01-02/a%20b.parquet", Some("2024-01-02")),
            ],
        );
        commit(
            root,
            1,
            &[
                add("day=2024-01-01/new.parquet", Some("2024-01-01")),
                remove("day=2024-01-01/old.parquet"),
                r#"{"commitInfo":{"operation":"DELETE"}}"#.into(),
            ],
        );
        directory
    }

    #[test]
    fn shows_only_the_rows_a_table_holds_now() {
        let directory = table();
        let root = directory.path();
        let source = ParquetSource::open(root).unwrap();
        assert_eq!(source.delta_version(), Some(1));
        assert_eq!((source.file_count(), source.row_count()), (2, 3));
        // The log's columns in its order, with the partition's type; `note` is in no file.
        let schema = source.schema();
        let columns = schema.fields().iter().map(|field| field.name().as_str());
        assert_eq!(columns.collect::<Vec<_>>(), ["note", "id", "day"]);
        assert_eq!(schema.field(2).data_type(), &DataType::Date32);
        assert!(matches!(schema.field(0).data_type(), DataType::List(_)));
        let all = ["1 2024-01-01", "3 2024-01-01", "4 2024-01-02"];
        assert_eq!(rows(&source, "note IS NULL"), all);
        assert_eq!(rows(&source, "day > 2024-01-01"), ["4 2024-01-02"]);
        let filter = FilterExpr::parse("day == 2024-01-02").unwrap();
        let read = source.row_groups().iter();
        let read = read.filter(|group| source.row_group_might_match(&filter, group));
        assert_eq!(read.count(), 1, "the other partition is skipped");

        // Files that aren't committed change nothing; a commit does.
        data(root, "day=2024-01-02/uncommitted.parquet", &[9]);
        assert!(source.check_changed(&|| false).unwrap().is_none());
        std::thread::sleep(std::time::Duration::from_millis(50));
        commit(root, 2, &[remove("day=2024-01-02/a%20b.parquet")]);
        assert!(source.check_changed(&|| false).unwrap().is_some());
        assert_eq!(ParquetSource::open(root).unwrap().row_count(), 2);
    }

    #[test]
    fn starts_from_the_newest_whole_checkpoint() {
        let directory = table();
        let root = directory.path();
        let state = [
            PROTOCOL.into(),
            metadata(json!({})),
            add("day=2024-01-01/new.parquet", Some("2024-01-01")),
            remove("day=2024-01-01/old.parquet"),
            add("day=2024-01-02/a%20b.parquet", Some("2024-01-02")),
        ];
        let both = ["1 2024-01-01", "3 2024-01-01", "4 2024-01-02"];
        let read = || {
            let source = ParquetSource::open(root).unwrap();
            (source.delta_version().unwrap(), rows(&source, "id > 0"))
        };
        // One file; the commits it covers were cleaned up.
        checkpoint(root, "00000000000000000001.checkpoint.parquet", &state);
        for version in 0..2 {
            std::fs::remove_file(log_file(root, &format!("{version:020}.json"))).unwrap();
        }
        assert_eq!(read(), (1, both.map(String::from).to_vec()));
        // An interrupted checkpoint in parts is passed over, then finished.
        commit(root, 2, &[remove("day=2024-01-01/new.parquet")]);
        let part =
            |part: u64| format!("00000000000000000002.checkpoint.{part:010}.0000000002.parquet");
        checkpoint(root, &part(1), &state[..2]);
        assert_eq!(read(), (2, vec![both[2].to_owned()]));
        std::fs::remove_file(log_file(root, "00000000000000000002.json")).unwrap();
        checkpoint(root, &part(2), &state[4..]);
        assert_eq!(read(), (2, vec![both[2].to_owned()]));
        // A "V2" checkpoint keeps its files in sidecars.
        checkpoint(root, "_sidecars/files.parquet", &state[2..]);
        let sidecar = json!({"sidecar": {"path": "files.parquet", "sizeInBytes": 1}}).to_string();
        let top = [state[0].clone(), state[1].clone(), sidecar].join("\n");
        let name = "00000000000000000003.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json";
        std::fs::write(log_file(root, name), top).unwrap();
        assert_eq!(read(), (3, both.map(String::from).to_vec()));
        // A gap after it can't be read past.
        commit(root, 5, &[]);
        assert!(
            error(root).contains("version 4 is missing"),
            "{}",
            error(root)
        );
    }

    #[test]
    fn refuses_tables_it_would_show_wrong() {
        let vector = json!({"storageType": "u", "pathOrInlineDv": "ab", "offset": 1});
        let deleted = json!({"add": {"path": "day=2024-01-01/new.parquet",
            "partitionValues": {"day": "2024-01-01"}, "deletionVector": vector}});
        let features = |names: Value| {
            json!({"protocol": {"minReaderVersion": 3, "readerFeatures": names}}).to_string()
        };
        let cases: Vec<(Vec<String>, &str)> = vec![
            (
                vec![remove("day=2024-01-01/new.parquet"), deleted.to_string()],
                "1 of its files have rows deleted through deletion vectors",
            ),
            (
                vec![metadata(json!({"delta.columnMapping.mode": "name"}))],
                "column mapping",
            ),
            (
                vec![features(json!(["v2Checkpoint", "catalogManaged"]))],
                "doesn't know: catalogManaged",
            ),
            (
                vec![r#"{"protocol":{"minReaderVersion":4}}"#.into()],
                "version 4; PAVI reads up to 3",
            ),
            (vec![add("../secret.parquet", None)], "not a path inside"),
            (vec![add("/etc/secret.parquet", None)], "not a path inside"),
            (vec![add("file:///data/x.parquet", None)], "a shallow clone"),
            (
                vec![add("x.parquet", Some("soon"))],
                "read the partition value of day for x.parquet",
            ),
            (
                vec![
                    remove("day=2024-01-01/new.parquet"),
                    remove("day=2024-01-02/a%20b.parquet"),
                ],
                "version 2 holds no data files",
            ),
            (vec!["{\"add\":".into()], "line 1"),
            (vec![add("gone.parquet", None)], "gone.parquet"),
        ];
        for (actions, message) in cases {
            let directory = table();
            commit(directory.path(), 2, &actions);
            let error = error(directory.path());
            assert!(error.contains(message), "{message}: {error}");
        }
        // Features that are on but change nothing yet are fine.
        let directory = table();
        commit(
            directory.path(),
            2,
            &[features(json!(["deletionVectors", "timestampNtz"]))],
        );
        assert_eq!(
            ParquetSource::open(directory.path()).unwrap().row_count(),
            3
        );
    }

    #[test]
    fn a_checkpoint_at_the_largest_version_does_not_overflow() {
        let directory = table();
        let root = directory.path();
        checkpoint(
            root,
            "18446744073709551615.checkpoint.parquet",
            &[
                PROTOCOL.into(),
                metadata(json!({})),
                add("day=2024-01-02/a%20b.parquet", Some("2024-01-02")),
            ],
        );
        let source = ParquetSource::open(root).unwrap();
        assert_eq!(source.delta_version(), Some(u64::MAX));
        assert_eq!(source.row_count(), 1);
    }

    #[test]
    fn a_log_past_the_limit_is_refused() {
        let mut state = State::new();
        state.bytes_left = 10;
        state.spend(10).unwrap();
        assert!(state.spend(1).unwrap_err().to_string().contains("256 MB"));
    }

    #[test]
    fn folders_around_and_inside_a_table_point_to_it() {
        let directory = table();
        let root = directory.path();
        let inside = error(&root.join("day=2024-01-01"));
        assert!(
            inside.contains("one partition of the Delta table"),
            "{inside}"
        );

        let lake = TempDir::new().unwrap();
        data(lake.path(), "events/a.parquet", &[1]);
        commit(&lake.path().join("events"), 0, &[]);
        let around = error(lake.path());
        assert!(around.contains("events is a Delta table"), "{around}");

        let iceberg = TempDir::new().unwrap();
        data(iceberg.path(), "data/a.parquet", &[1]);
        std::fs::create_dir(iceberg.path().join("metadata")).unwrap();
        // A folder that is only called metadata is like any other.
        assert_eq!(ParquetSource::open(iceberg.path()).unwrap().row_count(), 1);
        std::fs::write(iceberg.path().join("metadata/v1.metadata.json"), "{}").unwrap();
        let refused = error(iceberg.path());
        assert!(refused.contains("is an Iceberg table"), "{refused}");
    }

    #[test]
    fn types_partition_values_as_the_log_says() {
        for (name, value, shown) in [
            ("integer", "007", "7"),
            ("string", "2024", "2024"),
            ("boolean", "true", "true"),
            ("decimal(6,2)", "1.50", "1.50"),
            ("double", "0.5", "0.5"),
            ("timestamp", "2024-01-02 03:04:05", "2024-01-02T03:04:05Z"),
            (
                "timestamp",
                "2024-01-02T03:04:05.000000Z",
                "2024-01-02T03:04:05Z",
            ),
            (
                "timestamp_ntz",
                "2024-01-02 03:04:05",
                "2024-01-02T03:04:05",
            ),
        ] {
            let data_type = partition_type(&primitive_type(name).unwrap());
            let values = constant_array(&data_type, Some(value), 2).unwrap();
            let text = crate::value::scalar_text(values.as_ref(), 1).unwrap();
            assert_eq!(text.as_deref(), Some(shown), "{name}");
        }
        assert_eq!(primitive_type("decimal(50,2)"), None);
        assert_eq!(primitive_type("interval"), None);
    }
}
