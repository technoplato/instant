//! Checking a stored row against the entity type that is about to read it.
//!
//! A typed entity's `from_value` is lenient: a field of the wrong type, or a
//! required field that is missing, becomes that type's default (`""`, `0`,
//! `false`). That is right for building a value from a row a caller trusts.
//! It is wrong for a row arriving from a server, where a default in a field's
//! place reads as data: an empty title, a count of zero.
//!
//! [`check_row`] says what does not fit, field by field, from the entity's
//! own definition, so a reader can refuse the row by name and not pass it on.
//!
//! One thing is not lenient even in `from_value`: a number in a field that
//! holds whole numbers. A stored `3.5` read into an `i64` has no honest
//! default (`0` is a count of zero, `3` is a different row), so
//! [`integer_field`] refuses it, and so does a number too large for the
//! field's type.

use crate::typed::InstantEntity;
use crate::value::Value;

/// One field of a stored row that does not fit its entity type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldProblem {
    /// The field's name. Empty when the row itself is not an object.
    pub field: String,
    /// The type the entity declares for it: `string`, `number`, `boolean`,
    /// `date`, `integer` for a number field that holds whole numbers, or
    /// `object` for the row.
    pub expected: String,
    /// What the row holds there: `nothing`, `string`, `number`, `boolean`,
    /// `list` or `object`; or `fraction` for a number that is not whole
    /// where an integer is declared.
    pub found: &'static str,
}

impl std::fmt::Display for FieldProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: expected {}, found {}", self.field, self.expected, self.found)
    }
}

fn kind(value: Option<&Value>) -> &'static str {
    match value {
        None | Some(Value::Null) => "nothing",
        Some(Value::Bool(_)) => "boolean",
        Some(Value::Int(_) | Value::Float(_)) => "number",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "list",
        Some(Value::Object(_)) => "object",
    }
}

/// Whether a stored number is whole: `3` and `3.0` are, `3.5` is not.
fn is_whole(value: &Value) -> bool {
    match value {
        Value::Int(_) => true,
        Value::Float(f) => f.0.is_finite() && f.0.fract() == 0.0,
        _ => false,
    }
}

/// Read a stored value into a field that holds whole numbers.
///
/// A whole number that fits the field's type is the field's value. A number
/// with a fraction, or one the type cannot hold, is an error that names the
/// field: there is no value to put in its place. Anything that is not a
/// number at all reads as `0`, the lenient default every other type has;
/// [`check_row`] is what names that.
pub fn integer_field<T: TryFrom<i64> + Default>(value: &Value, field: &str) -> Result<T, String> {
    let whole = match value {
        Value::Int(i) => *i,
        Value::Float(f) if is_whole(value) && f.0 >= i64::MIN as f64 && f.0 < i64::MAX as f64 => f.0 as i64,
        Value::Float(f) => {
            return Err(format!("field {field}: expected a whole number, found {}", f.0));
        }
        _ => return Ok(T::default()),
    };
    T::try_from(whole).map_err(|_| {
        format!(
            "field {field}: {whole} does not fit in {}",
            std::any::type_name::<T>()
        )
    })
}

/// Whether a value of this kind is one of the declared type.
fn is_of(found: &str, declared: &str) -> bool {
    match (found, declared) {
        (_, "json" | "any") => true,
        ("string", "string") | ("number", "number") | ("boolean", "boolean") => true,
        // A date is stored as text or as a number of milliseconds.
        ("string" | "number", "date") => true,
        _ => false,
    }
}

/// What is wrong with a value in a field that is `declared` to be `string`,
/// `number`, `boolean` or `date`. Nothing is, when there is no value, or for
/// a type that is not one of these.
pub fn check_value(field: &str, value: &Value, declared: &str) -> Option<FieldProblem> {
    let found = kind(Some(value));
    let is_known = matches!(declared, "string" | "number" | "boolean" | "date");
    (is_known && found != "nothing" && !is_of(found, declared)).then(|| FieldProblem {
        field: field.to_string(),
        expected: declared.to_string(),
        found,
    })
}

/// What in `row` does not fit `E`: a required field that is missing or null,
/// a field whose value is not of the declared type, or a number with a
/// fraction in a field that holds whole numbers
/// ([`InstantEntity::integer_fields`]). Empty when the row fits. Fields the
/// entity does not declare are not looked at.
pub fn check_row<E: InstantEntity>(row: &Value) -> Vec<FieldProblem> {
    let Some(fields) = row.as_object() else {
        return vec![FieldProblem {
            field: String::new(),
            expected: "object".to_string(),
            found: kind(Some(row)),
        }];
    };
    let definition = E::entity_def();
    let mut declared: Vec<_> = definition.attrs.iter().collect();
    declared.sort_by(|a, b| a.0.cmp(b.0));
    let integers = E::integer_fields();

    let mut problems = Vec::new();
    for (name, attr) in declared {
        let value = fields.get(name);
        let found = kind(value);
        let fits = match found {
            "nothing" => !attr.required,
            _ => is_of(found, &attr.value_type),
        };
        if !fits {
            problems.push(FieldProblem {
                field: name.clone(),
                expected: attr.value_type.clone(),
                found,
            });
        } else if found == "number"
            && attr.value_type == "number"
            && integers.contains(&name.as_str())
            && !value.is_some_and(is_whole)
        {
            problems.push(FieldProblem {
                field: name.clone(),
                expected: "integer".to_string(),
                found: "fraction",
            });
        }
    }
    problems
}
