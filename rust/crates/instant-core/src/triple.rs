use crate::value::Value;

/// A triple: [entity_id, attr_id, value, created_at]
pub type Triple = (Value, Value, Value, Value);

/// Create a triple from parts.
pub fn make_triple(e: Value, a: Value, v: Value, t: Value) -> Triple {
    (e, a, v, t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn make_triple_basic() {
        let t = make_triple(
            Value::String("entity-1".into()),
            Value::String("attr-1".into()),
            Value::String("hello".into()),
            Value::Int(1000),
        );
        assert_eq!(t.0, Value::String("entity-1".into()));
        assert_eq!(t.1, Value::String("attr-1".into()));
        assert_eq!(t.2, Value::String("hello".into()));
        assert_eq!(t.3, Value::Int(1000));
    }
}
