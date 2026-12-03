//! Recursive-descent GraphQL document & input-value lexer and parser.
//!
//! Supports:
//! - Anonymous and named `query`, `mutation`, and `subscription` operations
//! - Multi-operation documents with `operationName` selection
//! - Variable definitions (`$status: String! = "open"`, `$ids: [Int!]`) and
//!   recursive `$var` binding across nested input objects and lists
//! - Nested input objects (`where: { status: { eq: "open" }, id: { in: [1, 2] } }`),
//!   lists, booleans, ints, floats, `null`, enums, standard escaped strings
//!   (`\"`, `\\`, `\/`, `\b`, `\f`, `\n`, `\r`, `\t`, `\uXXXX`), and `"""..."""`
//!   block strings
//! - `#` line comments and optional commas anywhere whitespace is valid
//! - Field aliases (`alias: field`), directives (`@include(if: $flag)`, `@skip(if: $flag)`),
//!   named fragment definitions (`fragment TypeRef on __Type { ... }`), fragment
//!   spreads (`...TypeRef`), and inline fragments (`... on Type { ... }`) with
//!   cycle detection

use std::collections::{HashMap, HashSet};

use super::engine::{
    Directive, FragmentDefinition, GraphQLError, ParsedDocument, ParsedSelection,
    VariableDefinition,
};
use super::OperationType;

/// Parsed AST value before `$variable` substitution.
#[derive(Debug, Clone, PartialEq)]
pub enum AstValue {
    /// Variable reference (`$name`, stored without leading `$`).
    Variable(String),
    /// `null` literal.
    Null,
    /// `true` or `false`.
    Bool(bool),
    /// 64-bit signed integer literal.
    Int(i64),
    /// IEEE-754 floating-point literal.
    Float(f64),
    /// Decoded string literal.
    String(String),
    /// Unquoted GraphQL enum literal (`ASC`, `OPEN`, `OBJECT`).
    Enum(String),
    /// List literal (`[v1, v2, ...]`).
    List(Vec<AstValue>),
    /// Input object literal (`{ k1: v1, k2: v2 }`).
    Object(Vec<(String, AstValue)>),
}

impl AstValue {
    /// Resolve this AST value into a [`serde_json::Value`], substituting any
    /// `$variable` references from `vars` (or `defaults`).
    pub fn resolve(
        &self,
        vars: &HashMap<String, serde_json::Value>,
        defaults: &HashMap<String, serde_json::Value>,
    ) -> Result<serde_json::Value, GraphQLError> {
        match self {
            AstValue::Variable(name) => {
                if let Some(v) = vars.get(name) {
                    Ok(v.clone())
                } else if let Some(d) = defaults.get(name) {
                    Ok(d.clone())
                } else {
                    Ok(serde_json::Value::Null)
                }
            }
            AstValue::Null => Ok(serde_json::Value::Null),
            AstValue::Bool(b) => Ok(serde_json::Value::Bool(*b)),
            AstValue::Int(i) => Ok(serde_json::Value::Number((*i).into())),
            AstValue::Float(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .ok_or_else(|| GraphQLError::parse_error("Non-finite float value")),
            AstValue::String(s) | AstValue::Enum(s) => Ok(serde_json::Value::String(s.clone())),
            AstValue::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.resolve(vars, defaults)?);
                }
                Ok(serde_json::Value::Array(out))
            }
            AstValue::Object(entries) => {
                let mut map = serde_json::Map::with_capacity(entries.len());
                for (k, v) in entries {
                    map.insert(k.clone(), v.resolve(vars, defaults)?);
                }
                Ok(serde_json::Value::Object(map))
            }
        }
    }

    /// Convert into JSON without variable substitution (`$foo` becomes `"$foo"`),
    /// used by `parse()` when no execution variables are supplied yet.
    pub fn to_unresolved_json(&self) -> Result<serde_json::Value, GraphQLError> {
        match self {
            AstValue::Variable(name) => Ok(serde_json::Value::String(format!("${name}"))),
            other => other.resolve(&HashMap::new(), &HashMap::new()),
        }
    }
}

/// Raw parsed GraphQL document (cached across requests before variable binding).
#[derive(Debug, Clone)]
pub struct RawDocument {
    pub operations: Vec<RawOperation>,
    pub fragments: HashMap<String, RawFragment>,
}

/// Raw operation definition.
#[derive(Debug, Clone)]
pub struct RawOperation {
    pub operation_type: OperationType,
    pub name: Option<String>,
    pub variables: Vec<RawVariableDef>,
    pub directives: Vec<RawDirective>,
    pub selections: Vec<RawSelectionItem>,
}

/// Raw variable definition (`$name: Type! = default`).
#[derive(Debug, Clone)]
pub struct RawVariableDef {
    pub name: String,
    pub var_type: String,
    pub non_null: bool,
    pub default_value: Option<AstValue>,
}

/// Raw fragment definition (`fragment Name on TypeCondition { ... }`).
#[derive(Debug, Clone)]
pub struct RawFragment {
    pub name: String,
    pub type_condition: String,
    pub selections: Vec<RawSelectionItem>,
}

/// Raw directive (`@name(arg: val)`).
#[derive(Debug, Clone)]
pub struct RawDirective {
    pub name: String,
    pub arguments: Vec<(String, AstValue)>,
}

/// Item inside a selection set (field, named fragment spread, or inline fragment).
#[derive(Debug, Clone)]
pub enum RawSelectionItem {
    Field(RawField),
    FragmentSpread {
        name: String,
        directives: Vec<RawDirective>,
    },
    InlineFragment {
        type_condition: Option<String>,
        directives: Vec<RawDirective>,
        selections: Vec<RawSelectionItem>,
    },
}

/// Raw field selection.
#[derive(Debug, Clone)]
pub struct RawField {
    pub alias: Option<String>,
    pub name: String,
    pub arguments: Vec<(String, AstValue)>,
    pub directives: Vec<RawDirective>,
    pub selections: Vec<RawSelectionItem>,
}

#[derive(Debug, Clone, PartialEq)]
enum TokenKind {
    Bang,
    Dollar,
    LParen,
    RParen,
    Spread,
    Colon,
    Equals,
    At,
    LBracket,
    RBracket,
    LBrace,
    Pipe,
    RBrace,
    Name(String),
    Int(i64),
    Float(f64),
    String(String),
    Eof,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokenKind,
    line: u32,
    col: u32,
}

struct Lexer<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    line: u32,
    col: u32,
}

impl<'a> Lexer<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            line: 1,
            col: 1,
        }
    }

    fn err(&self, msg: impl Into<String>) -> GraphQLError {
        GraphQLError::parse_error(msg).with_location(self.line, self.col)
    }

    fn peek_byte(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ignored(&mut self) {
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            match b {
                b' ' | b'\t' | b',' => {
                    self.pos += 1;
                    self.col += 1;
                }
                b'\n' => {
                    self.pos += 1;
                    self.line += 1;
                    self.col = 1;
                }
                b'\r' => {
                    self.pos += 1;
                    if self.peek_byte() == Some(b'\n') {
                        self.pos += 1;
                    }
                    self.line += 1;
                    self.col = 1;
                }
                b'#' => {
                    while self.pos < self.bytes.len() {
                        let c = self.bytes[self.pos];
                        if c == b'\n' || c == b'\r' {
                            break;
                        }
                        self.pos += 1;
                    }
                }
                0xEF if self.bytes.get(self.pos..self.pos + 3) == Some(&[0xEF, 0xBB, 0xBF]) => {
                    self.pos += 3;
                    self.col += 1;
                }
                _ => break,
            }
        }
    }

    fn next_token(&mut self) -> Result<Token, GraphQLError> {
        self.skip_ignored();
        let line = self.line;
        let col = self.col;
        let Some(b) = self.peek_byte() else {
            return Ok(Token {
                kind: TokenKind::Eof,
                line,
                col,
            });
        };

        let single = |lexer: &mut Self, kind: TokenKind| {
            lexer.pos += 1;
            lexer.col += 1;
            Ok(Token { kind, line, col })
        };

        match b {
            b'!' => single(self, TokenKind::Bang),
            b'$' => single(self, TokenKind::Dollar),
            b'(' => single(self, TokenKind::LParen),
            b')' => single(self, TokenKind::RParen),
            b':' => single(self, TokenKind::Colon),
            b'=' => single(self, TokenKind::Equals),
            b'@' => single(self, TokenKind::At),
            b'[' => single(self, TokenKind::LBracket),
            b']' => single(self, TokenKind::RBracket),
            b'{' => single(self, TokenKind::LBrace),
            b'|' => single(self, TokenKind::Pipe),
            b'}' => single(self, TokenKind::RBrace),
            b'.' => {
                if self.bytes.get(self.pos..self.pos + 3) == Some(b"...") {
                    self.pos += 3;
                    self.col += 3;
                    Ok(Token {
                        kind: TokenKind::Spread,
                        line,
                        col,
                    })
                } else {
                    Err(self.err("Unexpected '.', expected '...'"))
                }
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                let start = self.pos;
                while let Some(c) = self.peek_byte() {
                    if c.is_ascii_alphanumeric() || c == b'_' {
                        self.pos += 1;
                        self.col += 1;
                    } else {
                        break;
                    }
                }
                Ok(Token {
                    kind: TokenKind::Name(self.src[start..self.pos].to_string()),
                    line,
                    col,
                })
            }
            b'-' | b'0'..=b'9' => self.lex_number(line, col),
            b'"' => {
                if self.bytes.get(self.pos..self.pos + 3) == Some(b"\"\"\"") {
                    self.lex_block_string(line, col)
                } else {
                    self.lex_string(line, col)
                }
            }
            other => Err(self.err(format!("Unexpected character {:?}", other as char))),
        }
    }

    fn lex_number(&mut self, line: u32, col: u32) -> Result<Token, GraphQLError> {
        let start = self.pos;
        if self.peek_byte() == Some(b'-') {
            self.pos += 1;
            self.col += 1;
        }
        let int_start = self.pos;
        while let Some(b'0'..=b'9') = self.peek_byte() {
            self.pos += 1;
            self.col += 1;
        }
        if self.pos == int_start {
            return Err(
                GraphQLError::parse_error("Invalid number literal").with_location(line, col)
            );
        }
        let mut is_float = false;
        if self.peek_byte() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            self.col += 1;
            let frac_start = self.pos;
            while let Some(b'0'..=b'9') = self.peek_byte() {
                self.pos += 1;
                self.col += 1;
            }
            if self.pos == frac_start {
                return Err(
                    GraphQLError::parse_error("Invalid float fraction").with_location(line, col)
                );
            }
        }
        if matches!(self.peek_byte(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            self.col += 1;
            if matches!(self.peek_byte(), Some(b'+' | b'-')) {
                self.pos += 1;
                self.col += 1;
            }
            let exp_start = self.pos;
            while let Some(b'0'..=b'9') = self.peek_byte() {
                self.pos += 1;
                self.col += 1;
            }
            if self.pos == exp_start {
                return Err(
                    GraphQLError::parse_error("Invalid float exponent").with_location(line, col)
                );
            }
        }
        let raw = &self.src[start..self.pos];
        if is_float {
            let f = raw
                .parse::<f64>()
                .map_err(|_| GraphQLError::parse_error("Invalid float").with_location(line, col))?;
            Ok(Token {
                kind: TokenKind::Float(f),
                line,
                col,
            })
        } else {
            let i = raw.parse::<i64>().map_err(|_| {
                GraphQLError::parse_error("Integer overflow").with_location(line, col)
            })?;
            Ok(Token {
                kind: TokenKind::Int(i),
                line,
                col,
            })
        }
    }

    fn lex_string(&mut self, line: u32, col: u32) -> Result<Token, GraphQLError> {
        self.pos += 1;
        self.col += 1;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let ch = self.src[self.pos..]
                .chars()
                .next()
                .ok_or_else(|| self.err("Invalid UTF-8 in string"))?;
            match ch {
                '"' => {
                    self.pos += 1;
                    self.col += 1;
                    return Ok(Token {
                        kind: TokenKind::String(out),
                        line,
                        col,
                    });
                }
                '\n' | '\r' => {
                    return Err(GraphQLError::parse_error("Unterminated string literal")
                        .with_location(line, col));
                }
                '\\' => {
                    self.pos += 1;
                    self.col += 1;
                    let esc = self.peek_byte().ok_or_else(|| {
                        GraphQLError::parse_error("Unterminated escape sequence")
                            .with_location(line, col)
                    })?;
                    self.pos += 1;
                    self.col += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let code = self.read_unicode_escape(line, col)?;
                            out.push(code);
                        }
                        other => {
                            return Err(GraphQLError::parse_error(format!(
                                "Invalid string escape '\\{}'",
                                other as char
                            ))
                            .with_location(line, col));
                        }
                    }
                }
                other => {
                    self.pos += other.len_utf8();
                    self.col += 1;
                    out.push(other);
                }
            }
        }
        Err(GraphQLError::parse_error("Unterminated string literal").with_location(line, col))
    }

    fn read_unicode_escape(&mut self, line: u32, col: u32) -> Result<char, GraphQLError> {
        if self.peek_byte() == Some(b'{') {
            self.pos += 1;
            self.col += 1;
            let start = self.pos;
            while let Some(b) = self.peek_byte() {
                if b == b'}' {
                    break;
                }
                self.pos += 1;
                self.col += 1;
            }
            if self.peek_byte() != Some(b'}') || self.pos == start {
                return Err(
                    GraphQLError::parse_error("Invalid \\u{...} escape").with_location(line, col)
                );
            }
            let hex = &self.src[start..self.pos];
            self.pos += 1;
            self.col += 1;
            let val = u32::from_str_radix(hex, 16).map_err(|_| {
                GraphQLError::parse_error("Invalid hex in \\u{...}").with_location(line, col)
            })?;
            return char::from_u32(val).ok_or_else(|| {
                GraphQLError::parse_error("Invalid Unicode scalar value").with_location(line, col)
            });
        }

        let hi = self.read_hex4(line, col)?;
        if (0xD800..=0xDBFF).contains(&hi) && self.bytes.get(self.pos..self.pos + 2) == Some(b"\\u")
        {
            self.pos += 2;
            self.col += 2;
            let lo = self.read_hex4(line, col)?;
            if (0xDC00..=0xDFFF).contains(&lo) {
                let combined = 0x10000 + (((hi as u32 - 0xD800) << 10) | (lo as u32 - 0xDC00));
                if let Some(c) = char::from_u32(combined) {
                    return Ok(c);
                }
            }
            return Err(
                GraphQLError::parse_error("Invalid UTF-16 surrogate pair").with_location(line, col)
            );
        }
        char::from_u32(hi as u32).ok_or_else(|| {
            GraphQLError::parse_error("Invalid \\uXXXX Unicode escape").with_location(line, col)
        })
    }

    fn read_hex4(&mut self, line: u32, col: u32) -> Result<u16, GraphQLError> {
        let end = self.pos + 4;
        if end > self.bytes.len() || !self.src.is_char_boundary(end) {
            return Err(
                GraphQLError::parse_error("Incomplete \\uXXXX escape").with_location(line, col)
            );
        }
        let hex = &self.src[self.pos..end];
        self.pos = end;
        self.col += 4;
        u16::from_str_radix(hex, 16)
            .map_err(|_| GraphQLError::parse_error("Invalid \\uXXXX hex").with_location(line, col))
    }

    fn lex_block_string(&mut self, line: u32, col: u32) -> Result<Token, GraphQLError> {
        self.pos += 3;
        self.col += 3;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            if self.bytes.get(self.pos..self.pos + 4) == Some(b"\\\"\"\"") {
                out.push_str("\"\"\"");
                self.pos += 4;
                self.col += 4;
                continue;
            }
            if self.bytes.get(self.pos..self.pos + 3) == Some(b"\"\"\"") {
                self.pos += 3;
                self.col += 3;
                return Ok(Token {
                    kind: TokenKind::String(out),
                    line,
                    col,
                });
            }
            let ch = self.src[self.pos..]
                .chars()
                .next()
                .ok_or_else(|| self.err("Invalid UTF-8 in block string"))?;
            self.pos += ch.len_utf8();
            if ch == '\n' {
                self.line += 1;
                self.col = 1;
            } else {
                self.col += 1;
            }
            out.push(ch);
        }
        Err(GraphQLError::parse_error("Unterminated block string").with_location(line, col))
    }
}

const MAX_PARSE_NESTING: usize = 64;

struct Parser<'a> {
    lexer: Lexer<'a>,
    cur: Token,
}

impl<'a> Parser<'a> {
    fn new(src: &'a str) -> Result<Self, GraphQLError> {
        let mut lexer = Lexer::new(src);
        let cur = lexer.next_token()?;
        Ok(Self { lexer, cur })
    }

    fn err(&self, msg: impl Into<String>) -> GraphQLError {
        GraphQLError::parse_error(msg).with_location(self.cur.line, self.cur.col)
    }

    fn bump(&mut self) -> Result<Token, GraphQLError> {
        let next = self.lexer.next_token()?;
        Ok(std::mem::replace(&mut self.cur, next))
    }

    fn expect(&mut self, want: &TokenKind, label: &str) -> Result<(), GraphQLError> {
        if &self.cur.kind == want {
            self.bump()?;
            Ok(())
        } else {
            Err(self.err(format!("Expected {label}")))
        }
    }

    fn expect_name(&mut self) -> Result<String, GraphQLError> {
        match &self.cur.kind {
            TokenKind::Name(_) => {
                let tok = self.bump()?;
                match tok.kind {
                    TokenKind::Name(s) => Ok(s),
                    _ => unreachable!(),
                }
            }
            _ => Err(self.err("Expected identifier")),
        }
    }

    fn parse_document(&mut self) -> Result<RawDocument, GraphQLError> {
        if self.cur.kind == TokenKind::Eof {
            return Err(self.err("Empty GraphQL document"));
        }
        let mut operations = Vec::new();
        let mut fragments = HashMap::new();

        while self.cur.kind != TokenKind::Eof {
            match &self.cur.kind {
                TokenKind::LBrace => {
                    let selections = self.parse_selection_set(0)?;
                    operations.push(RawOperation {
                        operation_type: OperationType::Query,
                        name: None,
                        variables: Vec::new(),
                        directives: Vec::new(),
                        selections,
                    });
                }
                TokenKind::Name(kw)
                    if kw == "query" || kw == "mutation" || kw == "subscription" =>
                {
                    operations.push(self.parse_operation()?);
                }
                TokenKind::Name(kw) if kw == "fragment" => {
                    let frag = self.parse_fragment_definition()?;
                    if fragments.contains_key(&frag.name) {
                        return Err(GraphQLError::validation_error(format!(
                            "Duplicate fragment definition '{}'",
                            frag.name
                        )));
                    }
                    fragments.insert(frag.name.clone(), frag);
                }
                _ => return Err(self.err("Invalid GraphQL top-level definition")),
            }
        }

        if operations.is_empty() {
            return Err(self.err("Document contains no executable operation"));
        }
        Ok(RawDocument {
            operations,
            fragments,
        })
    }

    fn parse_operation(&mut self) -> Result<RawOperation, GraphQLError> {
        let kw = self.expect_name()?;
        let operation_type = match kw.as_str() {
            "query" => OperationType::Query,
            "mutation" => OperationType::Mutation,
            "subscription" => OperationType::Subscription,
            _ => return Err(self.err("Expected operation type")),
        };
        let name = match &self.cur.kind {
            TokenKind::Name(_) => Some(self.expect_name()?),
            _ => None,
        };
        let variables = if self.cur.kind == TokenKind::LParen {
            self.parse_variable_definitions()?
        } else {
            Vec::new()
        };
        let directives = self.parse_directives(0)?;
        let selections = self.parse_selection_set(0)?;
        Ok(RawOperation {
            operation_type,
            name,
            variables,
            directives,
            selections,
        })
    }

    fn parse_variable_definitions(&mut self) -> Result<Vec<RawVariableDef>, GraphQLError> {
        self.expect(&TokenKind::LParen, "'('")?;
        let mut defs = Vec::new();
        while self.cur.kind != TokenKind::RParen {
            if self.cur.kind == TokenKind::Eof {
                return Err(self.err("Unclosed variable definitions '('"));
            }
            self.expect(&TokenKind::Dollar, "'$'")?;
            let name = self.expect_name()?;
            self.expect(&TokenKind::Colon, "':'")?;
            let (var_type, non_null) = self.parse_type_ref(0)?;
            let default_value = if self.cur.kind == TokenKind::Equals {
                self.bump()?;
                Some(self.parse_value(false, 0)?)
            } else {
                None
            };
            let _ = self.parse_directives(0)?;
            defs.push(RawVariableDef {
                name,
                var_type,
                non_null,
                default_value,
            });
        }
        self.expect(&TokenKind::RParen, "')'")?;
        Ok(defs)
    }

    fn parse_type_ref(&mut self, depth: usize) -> Result<(String, bool), GraphQLError> {
        if depth > MAX_PARSE_NESTING {
            return Err(self.err("Type nesting too deep"));
        }
        let base = if self.cur.kind == TokenKind::LBracket {
            self.bump()?;
            let (inner, _) = self.parse_type_ref(depth + 1)?;
            self.expect(&TokenKind::RBracket, "']'")?;
            format!("[{inner}]")
        } else {
            self.expect_name()?
        };
        if self.cur.kind == TokenKind::Bang {
            self.bump()?;
            Ok((format!("{base}!"), true))
        } else {
            Ok((base, false))
        }
    }

    fn parse_fragment_definition(&mut self) -> Result<RawFragment, GraphQLError> {
        let _ = self.expect_name()?; // "fragment"
        let name = self.expect_name()?;
        if name == "on" {
            return Err(self.err("Fragment cannot be named 'on'"));
        }
        let on_kw = self.expect_name()?;
        if on_kw != "on" {
            return Err(self.err("Expected 'on' in fragment definition"));
        }
        let type_condition = self.expect_name()?;
        let _ = self.parse_directives(0)?;
        let selections = self.parse_selection_set(0)?;
        Ok(RawFragment {
            name,
            type_condition,
            selections,
        })
    }

    fn parse_selection_set(&mut self, depth: usize) -> Result<Vec<RawSelectionItem>, GraphQLError> {
        if depth > MAX_PARSE_NESTING {
            return Err(self.err("Selection set nesting exceeds limit"));
        }
        self.expect(&TokenKind::LBrace, "'{'")?;
        let mut items = Vec::new();
        while self.cur.kind != TokenKind::RBrace {
            if self.cur.kind == TokenKind::Eof {
                return Err(self.err("Unmatched '{' in selection set"));
            }
            if self.cur.kind == TokenKind::Spread {
                self.bump()?;
                match &self.cur.kind {
                    TokenKind::Name(w) if w == "on" => {
                        self.bump()?;
                        let cond = self.expect_name()?;
                        let directives = self.parse_directives(depth + 1)?;
                        let selections = self.parse_selection_set(depth + 1)?;
                        items.push(RawSelectionItem::InlineFragment {
                            type_condition: Some(cond),
                            directives,
                            selections,
                        });
                    }
                    TokenKind::At | TokenKind::LBrace => {
                        let directives = self.parse_directives(depth + 1)?;
                        let selections = self.parse_selection_set(depth + 1)?;
                        items.push(RawSelectionItem::InlineFragment {
                            type_condition: None,
                            directives,
                            selections,
                        });
                    }
                    TokenKind::Name(_) => {
                        let name = self.expect_name()?;
                        let directives = self.parse_directives(depth + 1)?;
                        items.push(RawSelectionItem::FragmentSpread { name, directives });
                    }
                    _ => {
                        return Err(
                            self.err("Expected fragment name or inline fragment after '...'")
                        )
                    }
                }
            } else {
                items.push(RawSelectionItem::Field(self.parse_field(depth + 1)?));
            }
        }
        self.expect(&TokenKind::RBrace, "'}'")?;
        Ok(items)
    }

    fn parse_field(&mut self, depth: usize) -> Result<RawField, GraphQLError> {
        let first = self.expect_name()?;
        let (alias, name) = if self.cur.kind == TokenKind::Colon {
            self.bump()?;
            (Some(first), self.expect_name()?)
        } else {
            (None, first)
        };
        let arguments = if self.cur.kind == TokenKind::LParen {
            self.parse_arguments(depth)?
        } else {
            Vec::new()
        };
        let directives = self.parse_directives(depth)?;
        let selections = if self.cur.kind == TokenKind::LBrace {
            self.parse_selection_set(depth)?
        } else {
            Vec::new()
        };
        Ok(RawField {
            alias,
            name,
            arguments,
            directives,
            selections,
        })
    }

    fn parse_arguments(&mut self, depth: usize) -> Result<Vec<(String, AstValue)>, GraphQLError> {
        self.expect(&TokenKind::LParen, "'('")?;
        let mut args = Vec::new();
        while self.cur.kind != TokenKind::RParen {
            if self.cur.kind == TokenKind::Eof {
                return Err(self.err("Unclosed '(' in arguments"));
            }
            let key = self.expect_name()?;
            self.expect(&TokenKind::Colon, "':'")?;
            let val = self.parse_value(true, depth + 1)?;
            args.push((key, val));
        }
        self.expect(&TokenKind::RParen, "')'")?;
        Ok(args)
    }

    fn parse_directives(&mut self, depth: usize) -> Result<Vec<RawDirective>, GraphQLError> {
        let mut out = Vec::new();
        while self.cur.kind == TokenKind::At {
            self.bump()?;
            let name = self.expect_name()?;
            let arguments = if self.cur.kind == TokenKind::LParen {
                self.parse_arguments(depth)?
            } else {
                Vec::new()
            };
            out.push(RawDirective { name, arguments });
        }
        Ok(out)
    }

    fn parse_value(&mut self, allow_vars: bool, depth: usize) -> Result<AstValue, GraphQLError> {
        if depth > MAX_PARSE_NESTING {
            return Err(self.err("Input value nesting exceeds limit"));
        }
        match &self.cur.kind {
            TokenKind::Dollar => {
                if !allow_vars {
                    return Err(self.err("Variables are not allowed in constant default values"));
                }
                self.bump()?;
                let name = self.expect_name()?;
                Ok(AstValue::Variable(name))
            }
            TokenKind::Int(_) => {
                let tok = self.bump()?;
                match tok.kind {
                    TokenKind::Int(i) => Ok(AstValue::Int(i)),
                    _ => unreachable!(),
                }
            }
            TokenKind::Float(_) => {
                let tok = self.bump()?;
                match tok.kind {
                    TokenKind::Float(f) => Ok(AstValue::Float(f)),
                    _ => unreachable!(),
                }
            }
            TokenKind::String(_) => {
                let tok = self.bump()?;
                match tok.kind {
                    TokenKind::String(s) => Ok(AstValue::String(s)),
                    _ => unreachable!(),
                }
            }
            TokenKind::Name(_) => {
                let tok = self.bump()?;
                match tok.kind {
                    TokenKind::Name(s) => match s.as_str() {
                        "null" => Ok(AstValue::Null),
                        "true" => Ok(AstValue::Bool(true)),
                        "false" => Ok(AstValue::Bool(false)),
                        _ => Ok(AstValue::Enum(s)),
                    },
                    _ => unreachable!(),
                }
            }
            TokenKind::LBracket => {
                self.bump()?;
                let mut items = Vec::new();
                while self.cur.kind != TokenKind::RBracket {
                    if self.cur.kind == TokenKind::Eof {
                        return Err(self.err("Unclosed '[' in list value"));
                    }
                    items.push(self.parse_value(allow_vars, depth + 1)?);
                }
                self.expect(&TokenKind::RBracket, "']'")?;
                Ok(AstValue::List(items))
            }
            TokenKind::LBrace => {
                self.bump()?;
                let mut entries = Vec::new();
                while self.cur.kind != TokenKind::RBrace {
                    if self.cur.kind == TokenKind::Eof {
                        return Err(self.err("Unclosed '{' in input object"));
                    }
                    let key = self.expect_name()?;
                    self.expect(&TokenKind::Colon, "':'")?;
                    let val = self.parse_value(allow_vars, depth + 1)?;
                    entries.push((key, val));
                }
                self.expect(&TokenKind::RBrace, "'}'")?;
                Ok(AstValue::Object(entries))
            }
            _ => Err(self.err("Expected GraphQL input value")),
        }
    }
}

/// Parse a GraphQL document string into a [`RawDocument`].
pub fn parse_raw_document(src: &str) -> Result<RawDocument, GraphQLError> {
    let mut parser = Parser::new(src)?;
    parser.parse_document()
}

/// Parse a standalone GraphQL value literal (`null`, `true`, `"hello"`, `{ a: [1, 2] }`, `$v`).
pub fn parse_standalone_value(src: &str) -> Result<AstValue, GraphQLError> {
    let mut parser = Parser::new(src)?;
    let val = parser.parse_value(true, 0)?;
    if parser.cur.kind != TokenKind::Eof {
        return Err(parser.err("Unexpected trailing tokens in value"));
    }
    Ok(val)
}

/// Select `operation_name`, bind `variables` (validating required `$var: Type!`
/// definitions), evaluate `@include`/`@skip` directives, and expand fragment
/// spreads into a concrete [`ParsedDocument`].
pub fn bind_document(
    raw: &RawDocument,
    operation_name: Option<&str>,
    variables: Option<&HashMap<String, serde_json::Value>>,
    strict_variables: bool,
) -> Result<ParsedDocument, GraphQLError> {
    let op = match operation_name.filter(|s| !s.is_empty()) {
        Some(want) => raw
            .operations
            .iter()
            .find(|o| o.name.as_deref() == Some(want))
            .ok_or_else(|| {
                GraphQLError::validation_error(format!("Unknown operation named '{want}'"))
            })?,
        None => {
            if raw.operations.len() == 1 {
                &raw.operations[0]
            } else {
                return Err(GraphQLError::validation_error(
                    "Must provide operation name if query contains multiple operations",
                ));
            }
        }
    };

    let empty_vars = HashMap::new();
    let runtime_vars = variables.unwrap_or(&empty_vars);
    let mut defaults = HashMap::new();
    let mut var_defs = Vec::with_capacity(op.variables.len());

    for def in &op.variables {
        let default_json = match &def.default_value {
            Some(ast) => {
                let resolved = ast.resolve(&empty_vars, &empty_vars)?;
                defaults.insert(def.name.clone(), resolved.clone());
                Some(resolved)
            }
            None => None,
        };
        if strict_variables && def.non_null {
            let provided = runtime_vars.get(&def.name).is_some_and(|v| !v.is_null())
                || default_json.as_ref().is_some_and(|v| !v.is_null());
            if !provided {
                return Err(GraphQLError::validation_error(format!(
                    "Variable '${}' of required type '{}' was not provided",
                    def.name, def.var_type
                )));
            }
        }
        var_defs.push(VariableDefinition {
            name: def.name.clone(),
            var_type: def.var_type.clone(),
            default_value: default_json,
        });
    }

    let mut visited = HashSet::new();
    let selections = expand_items(
        &op.selections,
        &raw.fragments,
        runtime_vars,
        &defaults,
        strict_variables,
        &mut visited,
    )?;

    let mut fragments = HashMap::new();
    for (name, frag) in &raw.fragments {
        let mut frag_visited = HashSet::new();
        frag_visited.insert(name.clone());
        let frag_sels = expand_items(
            &frag.selections,
            &raw.fragments,
            runtime_vars,
            &defaults,
            strict_variables,
            &mut frag_visited,
        )?;
        fragments.insert(
            name.clone(),
            FragmentDefinition {
                name: frag.name.clone(),
                type_condition: frag.type_condition.clone(),
                selections: frag_sels,
            },
        );
    }

    Ok(ParsedDocument {
        operation_type: op.operation_type,
        operation_name: op.name.clone(),
        selections,
        variable_definitions: var_defs,
        fragments,
    })
}

fn directives_include(
    directives: &[RawDirective],
    vars: &HashMap<String, serde_json::Value>,
    defaults: &HashMap<String, serde_json::Value>,
    strict_variables: bool,
) -> Result<bool, GraphQLError> {
    if !strict_variables {
        return Ok(true);
    }
    for dir in directives {
        if dir.name == "skip" {
            if let Some((_, val)) = dir.arguments.iter().find(|(k, _)| k == "if") {
                if val.resolve(vars, defaults)?.as_bool() == Some(true) {
                    return Ok(false);
                }
            }
        } else if dir.name == "include" {
            if let Some((_, val)) = dir.arguments.iter().find(|(k, _)| k == "if") {
                if val.resolve(vars, defaults)?.as_bool() == Some(false) {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

fn expand_items(
    items: &[RawSelectionItem],
    fragments: &HashMap<String, RawFragment>,
    vars: &HashMap<String, serde_json::Value>,
    defaults: &HashMap<String, serde_json::Value>,
    strict_variables: bool,
    visited: &mut HashSet<String>,
) -> Result<Vec<ParsedSelection>, GraphQLError> {
    let mut out = Vec::new();
    for item in items {
        match item {
            RawSelectionItem::Field(field) => {
                if !directives_include(&field.directives, vars, defaults, strict_variables)? {
                    continue;
                }
                let mut arguments = HashMap::with_capacity(field.arguments.len());
                for (k, v) in &field.arguments {
                    let resolved = if strict_variables {
                        v.resolve(vars, defaults)?
                    } else {
                        v.to_unresolved_json()?
                    };
                    arguments.insert(k.clone(), resolved);
                }
                let mut directives = Vec::with_capacity(field.directives.len());
                for d in &field.directives {
                    let mut d_args = HashMap::with_capacity(d.arguments.len());
                    for (k, v) in &d.arguments {
                        let resolved = if strict_variables {
                            v.resolve(vars, defaults)?
                        } else {
                            v.to_unresolved_json()?
                        };
                        d_args.insert(k.clone(), resolved);
                    }
                    directives.push(Directive {
                        name: d.name.clone(),
                        arguments: d_args,
                    });
                }
                let selections = expand_items(
                    &field.selections,
                    fragments,
                    vars,
                    defaults,
                    strict_variables,
                    visited,
                )?;
                out.push(ParsedSelection {
                    name: field.name.clone(),
                    alias: field.alias.clone(),
                    arguments,
                    selections,
                    directives,
                });
            }
            RawSelectionItem::FragmentSpread { name, directives } => {
                if !directives_include(directives, vars, defaults, strict_variables)? {
                    continue;
                }
                let frag = fragments.get(name).ok_or_else(|| {
                    GraphQLError::validation_error(format!("Unknown fragment '{name}'"))
                })?;
                if !visited.insert(name.clone()) {
                    return Err(GraphQLError::validation_error(format!(
                        "Cannot spread fragment '{name}' within itself"
                    )));
                }
                let expanded = expand_items(
                    &frag.selections,
                    fragments,
                    vars,
                    defaults,
                    strict_variables,
                    visited,
                )?;
                visited.remove(name);
                out.extend(expanded);
            }
            RawSelectionItem::InlineFragment {
                directives,
                selections,
                ..
            } => {
                if !directives_include(directives, vars, defaults, strict_variables)? {
                    continue;
                }
                let expanded = expand_items(
                    selections,
                    fragments,
                    vars,
                    defaults,
                    strict_variables,
                    visited,
                )?;
                out.extend(expanded);
            }
        }
    }
    Ok(out)
}
