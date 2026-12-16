//! A Delta table's columns, and where each of its files keeps them (ADR 0040).
//!
//! With column mapping, files store a column under a name that never changes, or
//! find it by its field ID, so the table can rename and drop columns without
//! rewriting them. Without it, the names in the files are the table's. Either
//! way a file may lack a column, or a field inside a nested one, that was added
//! after it was written.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::{Context, Result, anyhow, bail};
use arrow_array::{
    Array, ArrayRef, ListArray, MapArray, StructArray, cast::AsArray, new_null_array,
};
use arrow_cast::{CastOptions, can_cast_types, cast_with_options};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, TimeUnit};
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, parquet_to_arrow_schema};
use parquet::file::metadata::ParquetMetaData;
use serde_json::Value;

use super::text;

/// Nested levels of a column type in the log.
const MAX_TYPE_DEPTH: usize = 32;

/// How a table's files say which column is which.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Mapping {
    /// By the table's own names.
    None,
    /// By physical names, given in the log.
    Name,
    /// By Parquet field IDs, given in the log.
    Id,
}

/// The columns of a table other than its partition columns, in its order.
#[derive(Debug)]
pub(crate) struct TableColumns {
    pub(crate) mapping: Mapping,
    pub(crate) columns: Vec<TableField>,
}

/// A column, or a field inside one, as the log gives it.
#[derive(Debug)]
pub(crate) struct TableField {
    pub(crate) name: String,
    /// Its name in the files, and in the log's partition values.
    pub(crate) physical: String,
    /// What files know it by: its name, its physical name or its field ID.
    key: String,
    field_type: TableType,
}

#[derive(Debug)]
enum TableType {
    Value(DataType),
    Struct(Vec<TableField>),
    List(Box<TableType>),
    Map(Box<TableType>, Box<TableType>),
}

/// The fields of a struct type as Delta writes it in JSON.
pub(super) fn parse_fields(
    schema: &Value,
    mapping: Mapping,
    depth: usize,
) -> Result<Vec<TableField>> {
    let fields = schema
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("a struct has no fields"))?
        .iter()
        .map(|field| {
            let name = text(field, "name")?;
            parse_field(field, name, mapping, depth).with_context(|| format!("column {name}"))
        })
        .collect::<Result<Vec<_>>>()?;
    // Two columns read from one would both look right.
    let mut seen = HashSet::new();
    for field in &fields {
        if !seen.insert(field.key.as_str()) {
            bail!("column {} is stored where another one is", field.name);
        }
    }
    Ok(fields)
}

fn parse_field(field: &Value, name: &str, mapping: Mapping, depth: usize) -> Result<TableField> {
    let field_type = field.get("type").ok_or_else(|| anyhow!("it has no type"))?;
    let metadata = |key: &str| field.get("metadata").and_then(|metadata| metadata.get(key));
    let physical = match mapping {
        Mapping::None => name,
        Mapping::Name | Mapping::Id => metadata("delta.columnMapping.physicalName")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("the log doesn't say what its files call it"))?,
    };
    let key = match mapping {
        Mapping::None | Mapping::Name => physical.to_owned(),
        Mapping::Id => metadata("delta.columnMapping.id")
            .and_then(Value::as_i64)
            .ok_or_else(|| anyhow!("the log doesn't give its ID"))?
            .to_string(),
    };
    Ok(TableField {
        name: name.to_owned(),
        physical: physical.to_owned(),
        key,
        field_type: parse_type(field_type, mapping, depth + 1)?,
    })
}

fn parse_type(data_type: &Value, mapping: Mapping, depth: usize) -> Result<TableType> {
    if depth > MAX_TYPE_DEPTH {
        bail!("its type is more than {MAX_TYPE_DEPTH} levels deep");
    }
    if let Some(name) = data_type.as_str() {
        return primitive_type(name)
            .map(TableType::Value)
            .ok_or_else(|| anyhow!("unknown type {name}"));
    }
    let nested = |name: &str| {
        let inner = data_type
            .get(name)
            .ok_or_else(|| anyhow!("its type has no {name}"))?;
        parse_type(inner, mapping, depth + 1).map(Box::new)
    };
    Ok(match text(data_type, "type")? {
        "struct" => TableType::Struct(parse_fields(data_type, mapping, depth)?),
        "array" => TableType::List(nested("elementType")?),
        "map" => TableType::Map(nested("keyType")?, nested("valueType")?),
        other => bail!("unknown type {other}"),
    })
}

pub(super) fn primitive_type(name: &str) -> Option<DataType> {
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

impl TableField {
    /// The type the log gives it: what a partition column, a nested column and a
    /// column no file has are read as. Files know the types of their other columns.
    pub(crate) fn data_type(&self) -> DataType {
        self.field_type.data_type()
    }

    fn field(&self) -> Field {
        Field::new(&self.name, self.data_type(), true)
    }
}

impl TableType {
    fn data_type(&self) -> DataType {
        match self {
            Self::Value(data_type) => data_type.clone(),
            Self::Struct(fields) => {
                DataType::Struct(fields.iter().map(TableField::field).collect())
            }
            Self::List(element) => DataType::new_list(element.data_type(), true),
            Self::Map(key, value) => {
                let entries = Fields::from(vec![
                    Field::new("key", key.data_type(), false),
                    Field::new("value", value.data_type(), true),
                ]);
                let entries = Field::new("key_value", DataType::Struct(entries), false);
                DataType::Map(Arc::new(entries), false)
            }
        }
    }
}

/// One file's columns as the table sees them.
#[derive(Debug)]
pub(crate) struct FileView {
    /// The columns it has, under the table's names.
    pub(crate) schema: Schema,
    /// Where each of them is among the file's top-level columns.
    pub(crate) stored: Vec<usize>,
    /// How to give a nested one the shape the log says.
    pub(crate) shapes: Vec<Option<Shape>>,
}

impl TableColumns {
    /// Each column under the table's name. `files` know how columns are stored, so
    /// one that some file has takes its type from there.
    pub(crate) fn schema(&self, files: &[FileView]) -> Schema {
        let mut stored = HashMap::new();
        for field in files.iter().flat_map(|file| file.schema.fields()) {
            stored.entry(field.name().as_str()).or_insert(field);
        }
        let fields = self.columns.iter().map(|column| {
            stored
                .get(column.name.as_str())
                .map_or_else(|| column.field(), |field| field.as_ref().clone())
        });
        Schema::new(fields.collect::<Vec<_>>())
    }

    /// Finds the table's columns in a file. `own` is the file's schema as it is
    /// read. Columns the table doesn't have are added without a mapping; with one
    /// they are columns it dropped.
    pub(crate) fn view(&self, own: &Schema, metadata: &ParquetMetaData) -> Result<FileView> {
        // An Arrow schema stored in the file replaces the IDs of the Parquet one.
        let with_ids = match self.mapping {
            Mapping::Id => Some(
                parquet_to_arrow_schema(metadata.file_metadata().schema_descr(), None)
                    .context("read the file's field IDs")?,
            ),
            Mapping::None | Mapping::Name => None,
        };
        let keys = with_ids.as_ref().unwrap_or(own).fields();
        if self.mapping == Mapping::Id && !has_ids(keys) {
            bail!("the table finds its columns by field ID, and this file has none");
        }
        let mut view = FileView {
            schema: Schema::empty(),
            stored: Vec::new(),
            shapes: Vec::new(),
        };
        let mut fields = Vec::new();
        let positions = positions(keys, self.mapping);
        for column in &self.columns {
            let Some(&(index, key)) = positions.get(column.key.as_str()) else {
                continue;
            };
            let stored = own
                .fields()
                .get(index)
                .ok_or_else(|| anyhow!("its schemas don't match"))?;
            let (data_type, shape) = match &column.field_type {
                TableType::Value(_) if !stored.data_type().is_nested() => {
                    (stored.data_type().clone(), None)
                }
                nested => {
                    let shape = shape(nested, stored.data_type(), key.data_type(), self.mapping)
                        .with_context(|| format!("column {}", column.name))?;
                    (nested.data_type(), Some(shape))
                }
            };
            fields.push(
                stored
                    .as_ref()
                    .clone()
                    .with_name(&column.name)
                    .with_data_type(data_type),
            );
            view.stored.push(index);
            view.shapes.push(shape);
        }
        if self.mapping == Mapping::None {
            let found = view.stored.iter().copied().collect::<HashSet<_>>();
            for (index, field) in own.fields().iter().enumerate() {
                if !found.contains(&index) {
                    fields.push(field.as_ref().clone());
                    view.stored.push(index);
                    view.shapes.push(None);
                }
            }
        }
        view.schema = Schema::new(fields);
        Ok(view)
    }
}

fn has_ids(fields: &Fields) -> bool {
    fields
        .iter()
        .any(|field| field.metadata().contains_key(PARQUET_FIELD_ID_META_KEY))
}

/// A file's `fields` and their positions, by what [`TableField::key`] calls them.
fn positions(fields: &Fields, mapping: Mapping) -> HashMap<&str, (usize, &FieldRef)> {
    let mut positions = HashMap::with_capacity(fields.len());
    for (index, field) in fields.iter().enumerate() {
        let key = match mapping {
            Mapping::None | Mapping::Name => Some(field.name()),
            Mapping::Id => field.metadata().get(PARQUET_FIELD_ID_META_KEY),
        };
        if let Some(key) = key {
            positions.entry(key.as_str()).or_insert((index, field));
        }
    }
    positions
}

/// How an array a file stores becomes one of the type the log gives. Fields are
/// found once, when the file is opened, and read by position.
#[derive(Debug)]
pub(crate) enum Shape {
    Value(DataType),
    /// Each field, and where the file keeps it; null where it doesn't.
    Struct(Fields, Vec<Option<(usize, Shape)>>),
    List {
        /// The list type the array is first made, if it is of another kind.
        stored: DataType,
        element: FieldRef,
        shape: Box<Shape>,
    },
    Map {
        entries: FieldRef,
        key: Box<Shape>,
        value: Box<Shape>,
    },
}

/// `key` is the same type as `stored`, with the names or IDs fields are found by.
fn shape(wanted: &TableType, stored: &DataType, key: &DataType, mapping: Mapping) -> Result<Shape> {
    let mismatch = || {
        anyhow!(
            "a file stores it as {stored}, but the table's log says {}",
            wanted.data_type()
        )
    };
    Ok(match wanted {
        TableType::Value(data_type) => {
            if stored.is_nested() || !can_cast_types(stored, data_type) {
                return Err(mismatch());
            }
            Shape::Value(data_type.clone())
        }
        TableType::Struct(fields) => {
            let (DataType::Struct(stored), DataType::Struct(keys)) = (stored, key) else {
                return Err(mismatch());
            };
            let positions = positions(keys, mapping);
            let shapes = fields
                .iter()
                .map(|field| {
                    let Some(&(index, key)) = positions.get(field.key.as_str()) else {
                        return Ok(None);
                    };
                    let stored = stored.get(index).ok_or_else(mismatch)?;
                    let shape = shape(
                        &field.field_type,
                        stored.data_type(),
                        key.data_type(),
                        mapping,
                    )
                    .with_context(|| format!("field {}", field.name))?;
                    Ok(Some((index, shape)))
                })
                .collect::<Result<Vec<_>>>()?;
            Shape::Struct(fields.iter().map(TableField::field).collect(), shapes)
        }
        TableType::List(element) => {
            let (Some(stored), Some(key)) = (element_of(stored), element_of(key)) else {
                return Err(mismatch());
            };
            Shape::List {
                stored: DataType::List(stored.clone()),
                element: Arc::new(Field::new_list_field(element.data_type(), true)),
                shape: Box::new(shape(
                    element,
                    stored.data_type(),
                    key.data_type(),
                    mapping,
                )?),
            }
        }
        TableType::Map(key_type, value_type) => {
            let (Some((stored_key, stored_value)), Some((key_key, value_key))) =
                (entries_of(stored), entries_of(key))
            else {
                return Err(mismatch());
            };
            let DataType::Map(entries, _) = wanted.data_type() else {
                return Err(mismatch());
            };
            Shape::Map {
                entries,
                key: Box::new(shape(key_type, stored_key, key_key, mapping)?),
                value: Box::new(shape(value_type, stored_value, value_key, mapping)?),
            }
        }
    })
}

fn element_of(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _)
        | DataType::ListView(element)
        | DataType::LargeListView(element) => Some(element),
        _ => None,
    }
}

fn entries_of(data_type: &DataType) -> Option<(&DataType, &DataType)> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    Some((fields.first()?.data_type(), fields.get(1)?.data_type()))
}

/// Casts, failing on a value that doesn't fit rather than making it null.
fn cast(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == data_type {
        return Ok(array.clone());
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    Ok(cast_with_options(array, data_type, &options)?)
}

impl Shape {
    pub(crate) fn apply(&self, array: &ArrayRef) -> Result<ArrayRef> {
        Ok(match self {
            Self::Value(data_type) => cast(array, data_type)?,
            Self::Struct(fields, shapes) => {
                let stored = array
                    .as_struct_opt()
                    .ok_or_else(|| anyhow!("a struct was read as {}", array.data_type()))?;
                let columns = fields
                    .iter()
                    .zip(shapes)
                    .map(|(field, shape)| match shape {
                        Some((index, shape)) => shape.apply(
                            stored
                                .columns()
                                .get(*index)
                                .ok_or_else(|| anyhow!("a struct was read without its fields"))?,
                        ),
                        None => Ok(new_null_array(field.data_type(), stored.len())),
                    })
                    .collect::<Result<Vec<_>>>()?;
                Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    columns,
                    stored.nulls().cloned(),
                    stored.len(),
                )?)
            }
            Self::List {
                stored,
                element,
                shape,
            } => {
                let list = cast(array, stored)?;
                let list = list
                    .as_list_opt::<i32>()
                    .ok_or_else(|| anyhow!("a list was read as {}", array.data_type()))?;
                Arc::new(ListArray::try_new(
                    element.clone(),
                    list.offsets().clone(),
                    shape.apply(list.values())?,
                    list.nulls().cloned(),
                )?)
            }
            Self::Map {
                entries,
                key,
                value,
            } => {
                let map = array
                    .as_map_opt()
                    .ok_or_else(|| anyhow!("a map was read as {}", array.data_type()))?;
                let DataType::Struct(fields) = entries.data_type() else {
                    bail!("a map has no entries");
                };
                let columns = vec![key.apply(map.keys())?, value.apply(map.values())?];
                Arc::new(MapArray::try_new(
                    entries.clone(),
                    map.offsets().clone(),
                    StructArray::try_new(fields.clone(), columns, None)?,
                    map.nulls().cloned(),
                    false,
                )?)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{fs::File, path::Path};

    use arrow_array::{RecordBatch, cast::AsArray, types::Int32Type};
    use parquet::arrow::ArrowWriter;
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;
    use crate::{FilterExpr, ParquetSource, Projection};

    /// A field of a schema in the log. `id` 0 leaves the mapping out.
    fn logged(name: &str, physical: &str, id: i32, data_type: Value) -> Value {
        let metadata = if id == 0 {
            json!({})
        } else {
            json!({"delta.columnMapping.physicalName": physical, "delta.columnMapping.id": id})
        };
        json!({"name": name, "type": data_type, "nullable": true, "metadata": metadata})
    }

    fn of_struct(fields: Vec<Value>) -> Value {
        json!({"type": "struct", "fields": fields})
    }

    /// A field of a file, with the field ID `id` unless it is 0.
    fn stored(name: &str, id: i32, data_type: DataType) -> Field {
        let field = Field::new(name, data_type, true);
        if id == 0 {
            return field;
        }
        let id = (PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
        field.with_metadata([id])
    }

    /// Writes `lines` of JSON as a Parquet file. `arrow` keeps the Arrow schema in it,
    /// as most writers other than Spark do.
    fn data(path: &Path, fields: Vec<Field>, lines: &str, arrow: bool) {
        let schema = Arc::new(Schema::new(fields));
        let mut reader = arrow_json::ReaderBuilder::new(schema.clone())
            .build(lines.as_bytes())
            .unwrap();
        let batch = reader.next().unwrap().unwrap();
        let options = parquet::arrow::arrow_writer::ArrowWriterOptions::new()
            .with_skip_arrow_metadata(!arrow);
        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new_with_options(file, schema, options).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn log(root: &Path, protocol: Value, mode: &str, schema: Vec<Value>, adds: &[Value]) {
        let partitions = schema
            .iter()
            .filter(|field| field["name"] == "Day")
            .map(|field| field["name"].clone())
            .collect::<Vec<_>>();
        let mut actions = vec![
            json!({"protocol": protocol}),
            json!({"metaData": {
                "schemaString": of_struct(schema).to_string(),
                "partitionColumns": partitions,
                "configuration": {"delta.columnMapping.mode": mode},
            }}),
        ];
        actions.extend_from_slice(adds);
        let lines = actions.iter().map(Value::to_string).collect::<Vec<_>>();
        let folder = root.join(super::super::LOG_FOLDER);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join(format!("{:020}.json", 0)), lines.join("\n")).unwrap();
    }

    fn all(source: &ParquetSource) -> RecordBatch {
        let columns = Projection::all(source.column_count());
        source.read_window(0, 100, &columns).unwrap()
    }

    fn json_rows(batch: &RecordBatch) -> Vec<Value> {
        let mut writer = arrow_json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, arrow_json::writer::LineDelimited>(Vec::new());
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        let bytes = writer.into_inner();
        bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect()
    }

    fn v2() -> Value {
        json!({"minReaderVersion": 2, "minWriterVersion": 5})
    }

    /// A table whose columns were renamed, dropped and added, at the top and inside
    /// a struct, a list and a map. `first` holds an older layout than `second`.
    fn mapped(root: &Path, mode: &str, arrow: bool) {
        let item = |fields: Vec<Field>| DataType::Struct(fields.into());
        let map = |value: DataType| {
            let entries = vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", value, true),
            ];
            DataType::Map(
                Arc::new(Field::new("key_value", item(entries), false)),
                false,
            )
        };
        // By ID, the names in the files must not matter.
        let name = |physical: &str, other: &str| {
            let name = if mode == "id" { other } else { physical };
            name.to_owned()
        };
        data(
            &root.join("first.parquet"),
            vec![
                stored("dropped", 9, DataType::Utf8),
                stored(&name("id", "a"), 1, DataType::Int32),
                stored(
                    &name("c-2", "b"),
                    2,
                    item(vec![
                        stored(&name("c-3", "c"), 3, DataType::Int32),
                        stored("gone", 10, DataType::Utf8),
                    ]),
                ),
                stored(
                    &name("c-5", "d"),
                    5,
                    DataType::new_list(
                        item(vec![stored(&name("c-6", "e"), 6, DataType::Utf8)]),
                        true,
                    ),
                ),
                stored(
                    &name("c-7", "f"),
                    7,
                    map(item(vec![stored(&name("c-8", "g"), 8, DataType::Int32)])),
                ),
            ],
            &[
                json!({"dropped": "x", name("id", "a"): 1,
                    name("c-2", "b"): {name("c-3", "c"): 10, "gone": "y"},
                    name("c-5", "d"): [{name("c-6", "e"): "p"}, null],
                    name("c-7", "f"): {"k": {name("c-8", "g"): 5}}}),
                json!({"dropped": "x", name("id", "a"): 2}),
            ]
            .map(|row| row.to_string())
            .join("\n"),
            arrow,
        );
        data(
            &root.join("second.parquet"),
            vec![
                stored(
                    "c-2",
                    2,
                    item(vec![
                        stored("c-4", 4, DataType::Utf8),
                        stored("c-3", 3, DataType::Int32),
                    ]),
                ),
                stored("id", 1, DataType::Int32),
            ],
            &json!({"id": 3, "c-2": {"c-3": 30, "c-4": "new"}}).to_string(),
            arrow,
        );
        let add = |path: &str, day: &str| json!({"add": {"path": path, "partitionValues": {"c-11": day}}});
        log(
            root,
            v2(),
            mode,
            vec![
                logged("Day", "c-11", 11, json!("date")),
                logged("Order ID", "id", 1, json!("integer")),
                // Took the name of a column that was dropped.
                logged("dropped", "c-12", 12, json!("long")),
                logged(
                    "Place",
                    "c-2",
                    2,
                    of_struct(vec![
                        logged("Number", "c-3", 3, json!("integer")),
                        logged("Text", "c-4", 4, json!("string")),
                    ]),
                ),
                logged(
                    "Items",
                    "c-5",
                    5,
                    json!({"type": "array", "containsNull": true, "elementType":
                        of_struct(vec![logged("Name", "c-6", 6, json!("string"))])}),
                ),
                logged(
                    "Counts",
                    "c-7",
                    7,
                    json!({"type": "map", "keyType": "string", "valueContainsNull": true,
                        "valueType": of_struct(vec![logged("N", "c-8", 8, json!("integer"))])}),
                ),
            ],
            &[
                add("first.parquet", "2024-01-01"),
                add("second.parquet", "2024-01-02"),
            ],
        );
    }

    #[test]
    fn shows_mapped_columns_under_the_tables_names() {
        for mode in ["name", "id"] {
            for arrow in [false, true] {
                let directory = TempDir::new().unwrap();
                mapped(directory.path(), mode, arrow);
                let source = ParquetSource::open(directory.path()).unwrap();
                assert_eq!(
                    json_rows(&all(&source)),
                    [
                        json!({"Order ID": 1, "dropped": null, "Place": {"Number": 10, "Text": null},
                            "Items": [{"Name": "p"}, null], "Counts": {"k": {"N": 5}},
                            "Day": "2024-01-01"}),
                        json!({"Order ID": 2, "dropped": null, "Place": null, "Items": null,
                            "Counts": null, "Day": "2024-01-01"}),
                        json!({"Order ID": 3, "dropped": null, "Place": {"Number": 30, "Text": "new"},
                            "Items": null, "Counts": null, "Day": "2024-01-02"}),
                    ],
                    "{mode} {arrow}"
                );

                // Filters read the mapped column, and its statistics skip files.
                let filter = FilterExpr::parse("Order ID > 2").unwrap();
                let groups = source.row_groups().iter();
                let read = groups.filter(|group| source.row_group_might_match(&filter, group));
                assert_eq!(read.count(), 1, "{mode} {arrow}");
                let columns = Projection::all(source.column_count());
                let found = source
                    .read_filtered_window(&filter, 0, 10, &columns)
                    .unwrap();
                assert_eq!(json_rows(&found)[0]["Place"]["Text"], "new");
                // Any one column reads alone, also one no file has.
                for column in 0..source.column_count() {
                    let one = Projection::columns(vec![column], source.column_count()).unwrap();
                    let batch = source.read_window(0, 10, &one).unwrap();
                    assert_eq!(batch.column(0), all(&source).column(column));
                }
            }
        }
    }

    #[test]
    fn swapped_names_do_not_swap_values() {
        for mode in ["name", "id"] {
            let directory = TempDir::new().unwrap();
            let root = directory.path();
            data(
                &root.join("x.parquet"),
                vec![
                    stored("a", 1, DataType::Int32),
                    stored("b", 2, DataType::Int32),
                ],
                r#"{"a": 1, "b": 2}"#,
                true,
            );
            log(
                root,
                json!({"minReaderVersion": 3, "readerFeatures": ["columnMapping"]}),
                mode,
                vec![
                    logged("b", "a", 1, json!("integer")),
                    logged("a", "b", 2, json!("integer")),
                ],
                &[json!({"add": {"path": "x.parquet"}})],
            );
            let batch = all(&ParquetSource::open(root).unwrap());
            assert_eq!(json_rows(&batch), [json!({"b": 1, "a": 2})], "{mode}");
        }
    }

    /// Reads a one-row file `a: 1`, with the field ID `id`.
    fn one(protocol: Value, mode: &str, schema: Vec<Value>, id: i32) -> Result<RecordBatch> {
        let directory = TempDir::new().unwrap();
        let root = directory.path();
        let fields = vec![stored("a", id, DataType::Int32)];
        data(&root.join("x.parquet"), fields, r#"{"a": 1}"#, true);
        log(
            root,
            protocol,
            mode,
            schema,
            &[json!({"add": {"path": "x.parquet"}})],
        );
        ParquetSource::open(root).map(|source| all(&source))
    }

    #[test]
    fn refuses_mappings_it_can_not_follow() {
        let int = || json!("integer");
        let both = || vec![logged("x", "a", 1, int()), logged("y", "a", 1, int())];
        for (mode, schema, id, message) in [
            (
                "name",
                vec![logged("x", "", 0, int())],
                1,
                "what its files call it",
            ),
            (
                "id",
                vec![logged("x", "a", 1, int())],
                0,
                "this file has none",
            ),
            ("name", both(), 1, "column y is stored where another one is"),
            ("id", both(), 1, "column y is stored where another one is"),
            (
                "path",
                vec![logged("x", "a", 1, int())],
                1,
                "doesn't know (path)",
            ),
            (
                "name",
                vec![logged(
                    "x",
                    "a",
                    1,
                    of_struct(vec![logged("y", "b", 2, int())]),
                )],
                1,
                "a file stores it as Int32",
            ),
        ] {
            let error = format!("{:#}", one(v2(), mode, schema, id).unwrap_err());
            assert!(error.contains(message), "{message}: {error}");
        }
    }

    #[test]
    fn maps_only_where_the_protocol_says_so() {
        let schema = || vec![logged("a", "c-1", 1, json!("integer"))];
        let value = |protocol: Value| {
            let batch = one(protocol, "name", schema(), 1).unwrap();
            json_rows(&batch)[0]["a"].clone()
        };
        assert_eq!(value(v2()), Value::Null);
        assert_eq!(value(json!({"minReaderVersion": 1})), 1);
        let features = json!({"minReaderVersion": 3, "readerFeatures": ["timestampNtz"]});
        assert_eq!(value(features), 1);
    }

    #[test]
    fn a_file_with_none_of_the_columns_keeps_its_rows() {
        let schema = vec![logged("new", "c-2", 2, json!("string"))];
        for mode in ["name", "id"] {
            let batch = one(v2(), mode, schema.clone(), 1).unwrap();
            assert_eq!(json_rows(&batch), [json!({"new": null})], "{mode}");
        }
    }

    /// Without a mapping, a field added inside a nested column is null in older files.
    #[test]
    fn nested_fields_added_later_are_null_in_older_files() {
        let directory = TempDir::new().unwrap();
        let root = directory.path();
        let place = |fields: Vec<Field>| vec![stored("place", 0, DataType::Struct(fields.into()))];
        let number = stored("n", 0, DataType::Int32);
        data(
            &root.join("a.parquet"),
            place(vec![number.clone()]),
            r#"{"place": {"n": 1}}"#,
            true,
        );
        data(
            &root.join("b.parquet"),
            place(vec![number, stored("t", 0, DataType::Utf8)]),
            r#"{"place": {"n": 2, "t": "x"}}"#,
            true,
        );
        log(
            root,
            json!({"minReaderVersion": 1}),
            "none",
            vec![logged(
                "place",
                "",
                0,
                of_struct(vec![
                    // Widened since the files were written.
                    logged("n", "", 0, json!("long")),
                    logged("t", "", 0, json!("string")),
                ]),
            )],
            &["a.parquet", "b.parquet"].map(|path| json!({"add": {"path": path}})),
        );
        let batch = all(&ParquetSource::open(root).unwrap());
        assert_eq!(
            json_rows(&batch),
            [
                json!({"place": {"n": 1, "t": null}}),
                json!({"place": {"n": 2, "t": "x"}}),
            ]
        );
        assert_eq!(
            batch.column(0).as_struct().column(0).data_type(),
            &DataType::Int64
        );
    }

    #[test]
    fn lists_and_maps_of_a_slice_keep_their_rows() {
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1)]),
            None,
            Some(vec![Some(2), None]),
            Some(vec![]),
        ]);
        let shape = Shape::List {
            stored: lists.data_type().clone(),
            element: Arc::new(Field::new_list_field(DataType::Int64, true)),
            shape: Box::new(Shape::Value(DataType::Int64)),
        };
        let slice: ArrayRef = Arc::new(lists.slice(1, 3));
        let shaped = shape.apply(&slice).unwrap();
        let expected = cast(&slice, shaped.data_type()).unwrap();
        assert_eq!(&shaped, &expected);
    }
}
