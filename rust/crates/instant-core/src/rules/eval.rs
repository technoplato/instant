//! ┌─────────────────────────────────────────────────┐
//! │  EVAL                                            │
//! │  CEL-like expression evaluator for rule strings  │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   "auth.id == data.creatorId"                    │
//! │         │                                        │
//! │         ▼                                        │
//! │   ┌──────────┐    ┌──────────────────┐           │
//! │   │ tokenize │───►│ Parser           │           │
//! │   └──────────┘    │  parse_or        │           │
//! │                   │   ├─ parse_and   │           │
//! │   Tokens:         │   ├─ parse_cmp   │           │
//! │   Ident Dot Ident │   ├─ parse_unary │           │
//! │   Eq              │   └─ parse_primary│          │
//! │   Ident Dot Ident │  resolve_root()  │           │
//! │                   └────────┬─────────┘           │
//! │                            │                     │
//! │                            ▼                     │
//! │                     Ok(bool) — truthy result      │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Permission rules are stored as CEL-like    │
//! │  expression strings. This evaluator is separate  │
//! │  from mod.rs so the tokenizer/parser/value       │
//! │  helpers can grow without bloating the rule type │
//! │  definitions.                                    │
//! │                                                  │
//! │  ALTERNATIVES: cel-rust crate — heavier than     │
//! │  needed; InstantDB uses a small subset of CEL    │
//! │  (no functions, no macros, no type checks).      │
//! │                                                  │
//! │  TESTED BY: inline #[cfg(test)] mod tests below  │
//! │  EDGE CASES: null comparisons, nested property   │
//! │  access, bind variable recursion, in-operator    │
//! │  on arrays, parenthesized sub-expressions,       │
//! │  missing auth/data contexts                      │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/rules/eval.rs         │
//! └─────────────────────────────────────────────────┘
//!
//! CEL-like expression evaluator for permission rule strings.
//!
//! Tokenizes and parses expressions such as `"auth.id == data.creatorId"`
//! against auth/data/newData JSON contexts. Supports property access,
//! comparisons (`==`, `!=`, `<`, `>`), logical operators (`&&`, `||`, `!`),
//! the `in` operator, and variable binds.
//!
//! Entry point: [`evaluate`].

use serde_json::Value;

// ---------------------------------------------------------------------------
// Rule expression evaluator
// ---------------------------------------------------------------------------

/// Evaluate an InstantDB rule expression against auth and data contexts.
///
/// Supports:
/// - Literals: `true`, `false`, `null`, strings, numbers
/// - Property access: `auth.id`, `data.creatorId`, `newData.title`
/// - Comparison: `==`, `!=`, `>`, `<`, `>=`, `<=`
/// - Logical: `&&`, `||`, `!`
/// - `in` operator: `auth.id in data.memberIds`
/// - Parenthesized expressions
pub fn evaluate(
    expr: &str,
    auth: Option<&Value>,
    data: Option<&Value>,
    new_data: Option<&Value>,
    binds: Option<&std::collections::HashMap<String, String>>,
) -> Result<bool, String> {
    let tokens = tokenize(expr)?;
    let mut parser = Parser::new(&tokens, auth, data, new_data, binds);
    let result = parser.parse_or()?;
    Ok(is_truthy(&result))
}

// ---------------------------------------------------------------------------
// Token types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Token {
    // Literals
    True,
    False,
    Null,
    String(String),
    Number(f64),

    // Identifiers and access
    Ident(String),
    Dot,

    // Operators
    Eq,       // ==
    NotEq,    // !=
    Gt,       // >
    Lt,       // <
    Gte,      // >=
    Lte,      // <=
    And,      // &&
    Or,       // ||
    Not,      // !
    In,       // in

    // Grouping
    LParen,
    RParen,
}

// ---------------------------------------------------------------------------
// Tokenizer
// ---------------------------------------------------------------------------

fn tokenize(input: &str) -> Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        match chars[i] {
            ' ' | '\t' | '\n' | '\r' => {
                i += 1;
            }
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            '.' => {
                tokens.push(Token::Dot);
                i += 1;
            }
            '=' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                tokens.push(Token::Eq);
                i += 2;
            }
            '!' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                tokens.push(Token::NotEq);
                i += 2;
            }
            '!' => {
                tokens.push(Token::Not);
                i += 1;
            }
            '>' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                tokens.push(Token::Gte);
                i += 2;
            }
            '>' => {
                tokens.push(Token::Gt);
                i += 1;
            }
            '<' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                tokens.push(Token::Lte);
                i += 2;
            }
            '<' => {
                tokens.push(Token::Lt);
                i += 1;
            }
            '&' if i + 1 < chars.len() && chars[i + 1] == '&' => {
                tokens.push(Token::And);
                i += 2;
            }
            '|' if i + 1 < chars.len() && chars[i + 1] == '|' => {
                tokens.push(Token::Or);
                i += 2;
            }
            '"' | '\'' => {
                let quote = chars[i];
                i += 1;
                let mut s = String::new();
                while i < chars.len() && chars[i] != quote {
                    if chars[i] == '\\' && i + 1 < chars.len() {
                        s.push(chars[i + 1]);
                        i += 2;
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                if i < chars.len() {
                    i += 1; // skip closing quote
                }
                tokens.push(Token::String(s));
            }
            c if c.is_ascii_digit() || c == '-' => {
                let start = i;
                if c == '-' {
                    i += 1;
                }
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    i += 1;
                }
                let num_str: String = chars[start..i].iter().collect();
                let n: f64 = num_str
                    .parse()
                    .map_err(|_| format!("invalid number: {}", num_str))?;
                tokens.push(Token::Number(n));
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                match word.as_str() {
                    "true" => tokens.push(Token::True),
                    "false" => tokens.push(Token::False),
                    "null" => tokens.push(Token::Null),
                    "in" => tokens.push(Token::In),
                    _ => tokens.push(Token::Ident(word)),
                }
            }
            c => {
                return Err(format!("unexpected character: '{}'", c));
            }
        }
    }

    Ok(tokens)
}

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
    auth: Option<&'a Value>,
    data: Option<&'a Value>,
    new_data: Option<&'a Value>,
    binds: Option<&'a std::collections::HashMap<String, String>>,
}

impl<'a> Parser<'a> {
    fn new(
        tokens: &'a [Token],
        auth: Option<&'a Value>,
        data: Option<&'a Value>,
        new_data: Option<&'a Value>,
        binds: Option<&'a std::collections::HashMap<String, String>>,
    ) -> Self {
        Self {
            tokens,
            pos: 0,
            auth,
            data,
            new_data,
            binds,
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn advance(&mut self) -> Option<&Token> {
        let tok = self.tokens.get(self.pos);
        self.pos += 1;
        tok
    }

    // Grammar:
    //   or_expr     = and_expr ( "||" and_expr )*
    //   and_expr    = compare_expr ( "&&" compare_expr )*
    //   compare_expr = unary_expr ( ("==" | "!=" | ">" | "<" | ">=" | "<=" | "in") unary_expr )?
    //   unary_expr  = "!" unary_expr | primary
    //   primary     = "true" | "false" | "null" | string | number | ident_chain | "(" or_expr ")"

    fn parse_or(&mut self) -> Result<Value, String> {
        let mut left = self.parse_and()?;
        while self.peek() == Some(&Token::Or) {
            self.advance();
            let right = self.parse_and()?;
            left = Value::Bool(is_truthy(&left) || is_truthy(&right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Value, String> {
        let mut left = self.parse_compare()?;
        while self.peek() == Some(&Token::And) {
            self.advance();
            let right = self.parse_compare()?;
            left = Value::Bool(is_truthy(&left) && is_truthy(&right));
        }
        Ok(left)
    }

    fn parse_compare(&mut self) -> Result<Value, String> {
        let left = self.parse_unary()?;

        let op = match self.peek() {
            Some(Token::Eq) => Some(Token::Eq),
            Some(Token::NotEq) => Some(Token::NotEq),
            Some(Token::Gt) => Some(Token::Gt),
            Some(Token::Lt) => Some(Token::Lt),
            Some(Token::Gte) => Some(Token::Gte),
            Some(Token::Lte) => Some(Token::Lte),
            Some(Token::In) => Some(Token::In),
            _ => None,
        };

        if let Some(op) = op {
            self.advance();
            let right = self.parse_unary()?;

            let result = match op {
                Token::Eq => values_equal(&left, &right),
                Token::NotEq => !values_equal(&left, &right),
                Token::Gt => compare_values(&left, &right) == Some(std::cmp::Ordering::Greater),
                Token::Lt => compare_values(&left, &right) == Some(std::cmp::Ordering::Less),
                Token::Gte => {
                    matches!(
                        compare_values(&left, &right),
                        Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                    )
                }
                Token::Lte => {
                    matches!(
                        compare_values(&left, &right),
                        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                    )
                }
                Token::In => {
                    if let Some(arr) = right.as_array() {
                        arr.iter().any(|item| values_equal(&left, item))
                    } else {
                        false
                    }
                }
                _ => false,
            };

            Ok(Value::Bool(result))
        } else {
            Ok(left)
        }
    }

    fn parse_unary(&mut self) -> Result<Value, String> {
        if self.peek() == Some(&Token::Not) {
            self.advance();
            let val = self.parse_unary()?;
            return Ok(Value::Bool(!is_truthy(&val)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Value, String> {
        match self.peek().cloned() {
            Some(Token::True) => {
                self.advance();
                Ok(Value::Bool(true))
            }
            Some(Token::False) => {
                self.advance();
                Ok(Value::Bool(false))
            }
            Some(Token::Null) => {
                self.advance();
                Ok(Value::Null)
            }
            Some(Token::String(s)) => {
                self.advance();
                Ok(Value::String(s))
            }
            Some(Token::Number(n)) => {
                self.advance();
                Ok(serde_json::json!(n))
            }
            Some(Token::LParen) => {
                self.advance();
                let val = self.parse_or()?;
                if self.peek() != Some(&Token::RParen) {
                    return Err("expected ')'".to_string());
                }
                self.advance();
                Ok(val)
            }
            Some(Token::Ident(name)) => {
                self.advance();
                let mut value = self.resolve_root(&name)?;

                // Property access chain: foo.bar.baz
                while self.peek() == Some(&Token::Dot) {
                    self.advance();
                    match self.peek().cloned() {
                        Some(Token::Ident(prop)) => {
                            self.advance();
                            value = value
                                .get(&prop)
                                .cloned()
                                .unwrap_or(Value::Null);
                        }
                        _ => return Err("expected property name after '.'".to_string()),
                    }
                }

                Ok(value)
            }
            other => Err(format!("unexpected token: {:?}", other)),
        }
    }

    fn resolve_root(&self, name: &str) -> Result<Value, String> {
        match name {
            "auth" => Ok(self.auth.cloned().unwrap_or(Value::Null)),
            "data" => Ok(self.data.cloned().unwrap_or(Value::Null)),
            "newData" => Ok(self.new_data.cloned().unwrap_or(Value::Null)),
            other => {
                // Check binds
                if let Some(binds) = self.binds {
                    if let Some(bind_expr) = binds.get(other) {
                        // Recursively evaluate the bind expression
                        let tokens = tokenize(bind_expr)?;
                        let mut parser =
                            Parser::new(&tokens, self.auth, self.data, self.new_data, None);
                        return parser.parse_or();
                    }
                }
                Err(format!("unknown identifier: '{}'", other))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Value helpers
// ---------------------------------------------------------------------------

fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().unwrap_or(0.0) != 0.0,
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(_) => true,
    }
}

fn values_equal(a: &Value, b: &Value) -> bool {
    a == b
}

fn compare_values(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            a.as_f64()?.partial_cmp(&b.as_f64()?)
        }
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn eval(expr: &str) -> bool {
        evaluate(expr, None, None, None, None).unwrap()
    }

    fn eval_with_auth(expr: &str, auth: &Value) -> bool {
        evaluate(expr, Some(auth), None, None, None).unwrap()
    }

    fn eval_with_auth_data(expr: &str, auth: &Value, data: &Value) -> bool {
        evaluate(expr, Some(auth), Some(data), None, None).unwrap()
    }

    #[test]
    fn literal_true() {
        assert!(eval("true"));
    }

    #[test]
    fn literal_false() {
        assert!(!eval("false"));
    }

    #[test]
    fn not_operator() {
        assert!(!eval("!true"));
        assert!(eval("!false"));
        assert!(eval("!null"));
    }

    #[test]
    fn string_equality() {
        assert!(eval("\"hello\" == \"hello\""));
        assert!(!eval("\"hello\" == \"world\""));
    }

    #[test]
    fn number_comparison() {
        assert!(eval("5 > 3"));
        assert!(eval("3 < 5"));
        assert!(eval("5 >= 5"));
        assert!(eval("5 <= 5"));
        assert!(!eval("3 > 5"));
    }

    #[test]
    fn null_comparison() {
        assert!(eval("null == null"));
        assert!(!eval("null != null"));
        assert!(eval("\"hello\" != null"));
    }

    #[test]
    fn logical_and() {
        assert!(eval("true && true"));
        assert!(!eval("true && false"));
        assert!(!eval("false && true"));
    }

    #[test]
    fn logical_or() {
        assert!(eval("true || false"));
        assert!(eval("false || true"));
        assert!(!eval("false || false"));
    }

    #[test]
    fn parenthesized() {
        assert!(eval("(true && false) || true"));
        assert!(!eval("true && (false || false)"));
    }

    #[test]
    fn auth_property_access() {
        let auth = json!({"id": "user-123", "email": "alice@test.com"});
        assert!(eval_with_auth("auth.id != null", &auth));
        assert!(eval_with_auth("auth.id == \"user-123\"", &auth));
        assert!(eval_with_auth("auth.email == \"alice@test.com\"", &auth));
    }

    #[test]
    fn auth_null_when_not_provided() {
        assert!(eval("auth.id == null"));
    }

    #[test]
    fn data_property_access() {
        let auth = json!({"id": "user-123"});
        let data = json!({"creatorId": "user-123", "title": "Hello"});
        assert!(eval_with_auth_data("auth.id == data.creatorId", &auth, &data));
        assert!(!eval_with_auth_data("auth.id != data.creatorId", &auth, &data));
    }

    #[test]
    fn nested_property_access() {
        let auth = json!({"profile": {"role": "admin"}});
        assert!(eval_with_auth("auth.profile.role == \"admin\"", &auth));
    }

    #[test]
    fn in_operator() {
        let data = json!({"memberIds": ["user-1", "user-2", "user-3"]});
        let auth = json!({"id": "user-2"});
        assert!(eval_with_auth_data("auth.id in data.memberIds", &auth, &data));

        let auth2 = json!({"id": "user-99"});
        assert!(!eval_with_auth_data("auth.id in data.memberIds", &auth2, &data));
    }

    #[test]
    fn bind_variables() {
        let auth = json!({"id": "user-123"});
        let data = json!({"creatorId": "user-123"});
        let mut binds = std::collections::HashMap::new();
        binds.insert("isOwner".to_string(), "auth.id == data.creatorId".to_string());

        let result = evaluate("isOwner", Some(&auth), Some(&data), None, Some(&binds)).unwrap();
        assert!(result);
    }

    #[test]
    fn complex_rule_expression() {
        let auth = json!({"id": "user-1", "role": "admin"});
        let data = json!({"creatorId": "user-1", "public": true});

        assert!(eval_with_auth_data(
            "data.public == true || auth.id == data.creatorId",
            &auth,
            &data
        ));

        assert!(eval_with_auth_data(
            "auth.role == \"admin\" && auth.id == data.creatorId",
            &auth,
            &data
        ));
    }

    #[test]
    fn tokenize_basic() {
        let tokens = tokenize("auth.id == \"hello\"").unwrap();
        assert_eq!(tokens.len(), 5);
        assert_eq!(tokens[0], Token::Ident("auth".into()));
        assert_eq!(tokens[1], Token::Dot);
        assert_eq!(tokens[2], Token::Ident("id".into()));
        assert_eq!(tokens[3], Token::Eq);
        assert_eq!(tokens[4], Token::String("hello".into()));
    }
}
