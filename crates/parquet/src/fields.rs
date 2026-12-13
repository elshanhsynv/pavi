//! Fields inside struct columns: `payload.user_id` names the `user_id` field of
//! the struct column `payload`. Filters and SQL calculations read a field's
//! values from its struct column here, so both agree on how a field is found
//! and on its nulls.

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use arrow_array::{Array, ArrayRef, BooleanArray, StructArray};
use arrow_schema::{DataType, Field, Schema};

/// A struct column's field, found by a path of field names below it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FieldPath {
    /// The top-level column the field is in.
    pub column: usize,
    /// The field's position at each level below the column; empty for the
    /// column itself.
    pub fields: Vec<usize>,
    /// The type of the values the path reads.
    pub data_type: DataType,
}

/// The field of a struct type called `name`: the field with that exact name,
/// else the one field whose name matches it ignoring case.
pub fn struct_field<'a>(data_type: &'a DataType, name: &str) -> Result<(usize, &'a Field)> {
    let DataType::Struct(fields) = data_type else {
        bail!("only a struct has fields, so .{name} can't be read from a {data_type} value");
    };
    if let Some(found) = fields.iter().position(|field| field.name() == name) {
        return Ok((found, &fields[found]));
    }
    let mut matches = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name().eq_ignore_ascii_case(name));
    match (matches.next(), matches.next()) {
        (Some((found, field)), None) => Ok((found, field.as_ref())),
        (Some(_), Some(_)) => {
            bail!("{name} matches more than one field; write it as it is spelled")
        }
        (None, _) => {
            let names = fields
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
                .join(", ");
            bail!("the struct has no field {name}; its fields are {names}")
        }
    }
}

/// Finds `text` written as `column.field.field…`: the longest start of it
/// that names a column of `schema`, then a field of that struct at each step.
/// `None` when no start of it names a column (it isn't a path).
pub fn find_path(schema: &Schema, text: &str) -> Result<Option<FieldPath>> {
    let dots = text
        .match_indices('.')
        .map(|(at, _)| at)
        .collect::<Vec<_>>();
    for &dot in dots.iter().rev() {
        let (name, rest) = (&text[..dot], &text[dot + 1..]);
        let Some(column) = schema
            .fields()
            .iter()
            .position(|field| field.name() == name)
        else {
            continue;
        };
        let mut data_type = schema.field(column).data_type();
        let mut fields = Vec::new();
        for part in rest.split('.') {
            let (found, field) = struct_field(data_type, part)
                .with_context(|| format!("{text}: {name} is not a struct with that field"))?;
            fields.push(found);
            data_type = field.data_type();
        }
        return Ok(Some(FieldPath {
            column,
            fields,
            data_type: data_type.clone(),
        }));
    }
    Ok(None)
}

/// The values of field `index` of a struct array, null wherever the struct
/// itself is null (a struct's own nulls are not repeated in its fields).
pub fn field_values(array: &dyn Array, index: usize) -> Result<ArrayRef> {
    let parent = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| anyhow!("only a struct has fields, not a {}", array.data_type()))?;
    let child = parent
        .columns()
        .get(index)
        .ok_or_else(|| anyhow!("the struct has no field {index}"))?;
    let Some(nulls) = parent.nulls().filter(|nulls| nulls.null_count() > 0) else {
        return Ok(Arc::clone(child));
    };
    let parent_null = BooleanArray::new(!nulls.inner(), None);
    Ok(arrow_select::nullif::nullif(child.as_ref(), &parent_null)?)
}

/// The values a path of field positions reads from a column's array.
pub fn path_values(array: &ArrayRef, fields: &[usize]) -> Result<ArrayRef> {
    let mut values = Arc::clone(array);
    for &index in fields {
        values = field_values(values.as_ref(), index)?;
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::Fields;

    fn inner() -> Fields {
        Fields::from(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("Name", DataType::Utf8, true),
        ])
    }

    fn payload(nulls: Option<Vec<bool>>) -> StructArray {
        StructArray::new(
            inner(),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
            nulls.map(Into::into),
        )
    }

    #[test]
    fn finds_fields_by_exact_name_then_ignoring_case() {
        let data_type = DataType::Struct(inner());
        assert_eq!(struct_field(&data_type, "id").unwrap().0, 0);
        assert_eq!(struct_field(&data_type, "NAME").unwrap().0, 1);
        let missing = struct_field(&data_type, "age").unwrap_err().to_string();
        assert!(missing.contains("its fields are id, Name"), "{missing}");
        let not_struct = struct_field(&DataType::Int32, "id")
            .unwrap_err()
            .to_string();
        assert!(
            not_struct.contains("only a struct has fields"),
            "{not_struct}"
        );
    }

    #[test]
    fn finds_paths_after_the_longest_column_name() {
        let deep = DataType::Struct(Fields::from(vec![Field::new(
            "user",
            DataType::Struct(inner()),
            true,
        )]));
        let schema = Schema::new(vec![
            Field::new("a.b", DataType::Struct(inner()), true),
            Field::new("a", deep, true),
        ]);
        let path = find_path(&schema, "a.b.id").unwrap().unwrap();
        assert_eq!((path.column, path.fields), (0, vec![0]));
        let path = find_path(&schema, "a.user.Name").unwrap().unwrap();
        assert_eq!((path.column, path.fields.clone()), (1, vec![0, 1]));
        assert_eq!(path.data_type, DataType::Utf8);
        assert!(find_path(&schema, "x.id").unwrap().is_none());
        assert!(find_path(&schema, "plain").unwrap().is_none());
        let error = find_path(&schema, "a.user.age").unwrap_err();
        assert!(format!("{error:#}").contains("no field age"), "{error:#}");
    }

    #[test]
    fn a_null_struct_makes_its_fields_null() {
        let values = field_values(&payload(Some(vec![true, true, false])), 1).unwrap();
        assert_eq!(values.null_count(), 1);
        assert!(values.is_null(2));
        let values = field_values(&payload(Some(vec![true, true, false])), 0).unwrap();
        assert_eq!(values.null_count(), 2);
        // Without struct nulls the field is returned as it is.
        let values = field_values(&payload(None), 0).unwrap();
        assert_eq!(values.null_count(), 1);
        let sliced = payload(Some(vec![false, true, true])).slice(1, 2);
        let values = field_values(&sliced, 1).unwrap();
        assert_eq!(values.len(), 2);
        assert_eq!(values.null_count(), 0);
    }
}
