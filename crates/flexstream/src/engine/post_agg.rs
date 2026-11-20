//! Post-aggregation expression evaluator.
//!
//! Evaluates arithmetic expressions on columns of a flushed RecordBatch.
//! Used to create derived columns from aggregated values after window flush.
//!
//! Supported syntax:
//! - Column references: `fl_total_bytes`
//! - Numeric literals: `8.0`, `300`, `1000000`
//! - Arithmetic: `+`, `-`, `*`, `/`
//! - Parentheses: `(a + b) * c`
//! - Conditional: `IF(cond, then, else)` where cond uses `>`, `<`, `>=`, `<=`, `=`, `!=`
//! - String prefix check: `STARTSWITH(col, 'prefix')` — returns 1.0 if string starts with prefix, else 0.0
//!   Example: `IF(STARTSWITH(type, 'fl_') > 0, byte_count_delta, 0)`
//! - Floor: `FLOOR(expr)` — largest integer ≤ value (useful for integer division before float multiply)
//!
//! ## Type preservation
//!
//! Output column types follow SQL semantics (Postgres/BigQuery compatible):
//! - Integer column ± integer column → Int64
//! - Integer column * integer literal → Int64
//! - Any float literal or float column in expression → Float64
//! - Division always → Float64 (can produce fractions)
//! - STARTSWITH → Float64 (returns 1.0/0.0)
//! - IF(cond, then, else) → Int64 iff both branches are Int64; Utf8 iff both are Utf8; else Float64
//!
//! The `eval()` hot path is unchanged (always returns f64). Type inference
//! happens once per expression before the row loop and selects the builder.

use arrow::array::{Array, ArrayRef, Float32Array, Float64Array, Float64Builder, Int64Array, Int64Builder, Int32Array, StringArray, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;
use ahash::AHashMap;

use crate::config::pipeline::PostAggExpression;

// ─── AST Nodes ───

#[derive(Debug, Clone)]
enum Expr {
    /// Float literal — contains a decimal point (e.g. `8.0`, `300.0`).
    Literal(f64),
    /// Integer literal — no decimal point (e.g. `8`, `300`, `1000000`).
    IntLiteral(i64),
    Column(String),
    /// String literal (e.g. `'fl_xport'`). Used as the RHS of `=`/`!=` string
    /// comparisons inside conditions. Restored after the post_agg rewrite dropped
    /// it — without this arm, quoted literals fall through to `Expr::Literal(0.0)`
    /// and every `col = 'text'` comparison becomes `col == ""` → always false.
    StrLiteral(String),
    BinOp { op: Op, left: Box<Expr>, right: Box<Expr> },
    If { cond: Box<Cond>, then_expr: Box<Expr>, else_expr: Box<Expr> },
    /// Returns 1.0 if the named string column starts with the given prefix, else 0.0.
    StartsWith { column: String, prefix: String },
    /// Returns 1.0 if the named string column equals the value exactly, else 0.0.
    Equals { column: String, value: String },
    /// Floor: largest integer ≤ value.
    Floor(Box<Expr>),
    /// IS_NOT_NULL(column) — 1.0 if the named column is non-null at this row, else 0.0.
    IsNotNull { column: String },
    /// IS_NULL(column) — 1.0 if the named column is null at this row, else 0.0.
    IsNull { column: String },
    /// INT cast: truncate any numeric value to Int64.
    IntCast(Box<Expr>),
    /// POW(base, exp) — base raised to exp. Always Float64.
    /// Enables dB→linear conversion: `POW(10, sinr / 10)`.
    Pow { base: Box<Expr>, exp: Box<Expr> },
    /// LOG10(value) — base-10 logarithm. Always Float64. Null when value <= 0.
    /// Enables linear→dB conversion: `10 * LOG10(sinr_linear)`.
    Log10(Box<Expr>),
    /// NULL() — SQL null literal. Produces a genuine Arrow null in the output
    /// (Float64 columns only; carried via `eval_is_null`). Used as the else arm
    /// of guarded expressions, e.g. `IF(sinr_linear > 0, ..., NULL())`.
    Null,
}

#[derive(Debug, Clone, Copy)]
enum Op { Add, Sub, Mul, Div }

#[derive(Debug, Clone)]
struct Cond {
    left: Box<Expr>,
    op: CmpOp,
    right: Box<Expr>,
}

#[derive(Debug, Clone, Copy)]
enum CmpOp { Gt, Lt, Gte, Lte, Eq, Neq }

// ─── Token ───

#[derive(Debug, Clone)]
enum Token {
    /// Float literal — scanned string contained a `.`.
    Number(f64),
    /// Integer literal — scanned string had no `.`.
    IntNumber(i64),
    Ident(String),
    Str(String),
    Plus, Minus, Star, Slash,
    LParen, RParen,
    Comma,
    Gt, Lt, Gte, Lte, EqEq, Neq,
    If,
    StartsWithKw,
    EqualsKw,
    FloorKw,
    IsNotNullKw,
    IsNullKw,
    IntKw,
    PowKw,
    Log10Kw,
    NullKw,
    Eof,
}

// ─── Tokenizer ───

fn tokenize(input: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        match chars[i] {
            ' ' | '\t' | '\n' | '\r' => { i += 1; }
            '+' => { tokens.push(Token::Plus); i += 1; }
            '-' => { tokens.push(Token::Minus); i += 1; }
            '*' => { tokens.push(Token::Star); i += 1; }
            '/' => { tokens.push(Token::Slash); i += 1; }
            '(' => { tokens.push(Token::LParen); i += 1; }
            ')' => { tokens.push(Token::RParen); i += 1; }
            ',' => { tokens.push(Token::Comma); i += 1; }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Gte); i += 2;
                } else {
                    tokens.push(Token::Gt); i += 1;
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Lte); i += 2;
                } else {
                    tokens.push(Token::Lt); i += 1;
                }
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Neq); i += 2;
                } else {
                    i += 1; // skip unknown
                }
            }
            '=' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::EqEq); i += 2;
                } else {
                    tokens.push(Token::EqEq); i += 1; // single = treated as ==
                }
            }
            c if c.is_ascii_digit() || c == '.' => {
                let start = i;
                let mut has_dot = false;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    if chars[i] == '.' { has_dot = true; }
                    i += 1;
                }
                let s: String = chars[start..i].iter().collect();
                if has_dot {
                    tokens.push(Token::Number(s.parse().unwrap_or(0.0)));
                } else {
                    // Integer literal — emit IntNumber for type-preserving inference.
                    // Fall back to Number(f64) if the value overflows i64 (extremely large literals).
                    match s.parse::<i64>() {
                        Ok(n) => tokens.push(Token::IntNumber(n)),
                        Err(_) => tokens.push(Token::Number(s.parse().unwrap_or(0.0))),
                    }
                }
            }
            '\'' => {
                i += 1;
                let start = i;
                while i < chars.len() && chars[i] != '\'' { i += 1; }
                let s: String = chars[start..i].iter().collect();
                tokens.push(Token::Str(s));
                if i < chars.len() { i += 1; } // consume closing quote
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                let s: String = chars[start..i].iter().collect();
                if s.eq_ignore_ascii_case("IF") {
                    tokens.push(Token::If);
                } else if s.eq_ignore_ascii_case("STARTSWITH") {
                    tokens.push(Token::StartsWithKw);
                } else if s.eq_ignore_ascii_case("EQUALS") {
                    tokens.push(Token::EqualsKw);
                } else if s.eq_ignore_ascii_case("FLOOR") {
                    tokens.push(Token::FloorKw);
                } else if s.eq_ignore_ascii_case("IS_NOT_NULL") {
                    tokens.push(Token::IsNotNullKw);
                } else if s.eq_ignore_ascii_case("IS_NULL") {
                    tokens.push(Token::IsNullKw);
                } else if s.eq_ignore_ascii_case("INT") {
                    tokens.push(Token::IntKw);
                } else if s.eq_ignore_ascii_case("POW") {
                    tokens.push(Token::PowKw);
                } else if s.eq_ignore_ascii_case("LOG10") {
                    tokens.push(Token::Log10Kw);
                } else if s.eq_ignore_ascii_case("NULL") {
                    tokens.push(Token::NullKw);
                } else {
                    tokens.push(Token::Ident(s));
                }
            }
            _ => { i += 1; } // skip unknown
        }
    }
    tokens.push(Token::Eof);
    tokens
}

// ─── Parser (recursive descent) ───

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self { Self { tokens, pos: 0 } }

    fn peek(&self) -> &Token {
        self.tokens.get(self.pos).unwrap_or(&Token::Eof)
    }

    fn advance(&mut self) -> Token {
        let t = self.tokens.get(self.pos).cloned().unwrap_or(Token::Eof);
        self.pos += 1;
        t
    }

    /// expr = term (('+' | '-') term)*
    fn parse_expr(&mut self) -> Expr {
        let mut left = self.parse_term();
        loop {
            match self.peek() {
                Token::Plus => { self.advance(); let right = self.parse_term(); left = Expr::BinOp { op: Op::Add, left: Box::new(left), right: Box::new(right) }; }
                Token::Minus => { self.advance(); let right = self.parse_term(); left = Expr::BinOp { op: Op::Sub, left: Box::new(left), right: Box::new(right) }; }
                _ => break,
            }
        }
        left
    }

    /// term = unary (('*' | '/') unary)*
    fn parse_term(&mut self) -> Expr {
        let mut left = self.parse_unary();
        loop {
            match self.peek() {
                Token::Star => { self.advance(); let right = self.parse_unary(); left = Expr::BinOp { op: Op::Mul, left: Box::new(left), right: Box::new(right) }; }
                Token::Slash => { self.advance(); let right = self.parse_unary(); left = Expr::BinOp { op: Op::Div, left: Box::new(left), right: Box::new(right) }; }
                _ => break,
            }
        }
        left
    }

    /// unary = '-' unary | primary
    fn parse_unary(&mut self) -> Expr {
        if matches!(self.peek(), Token::Minus) {
            self.advance();
            let e = self.parse_unary();
            // Preserve integer type for negated integer literals.
            return match e {
                Expr::IntLiteral(n) => Expr::IntLiteral(-n),
                other => Expr::BinOp { op: Op::Mul, left: Box::new(Expr::Literal(-1.0)), right: Box::new(other) },
            };
        }
        self.parse_primary()
    }

    /// primary = number | ident | '(' expr ')' | IF(cond, then, else)
    fn parse_primary(&mut self) -> Expr {
        match self.advance() {
            Token::Number(n) => Expr::Literal(n),
            Token::IntNumber(n) => Expr::IntLiteral(n),
            Token::Str(s) => Expr::StrLiteral(s),
            Token::Ident(name) => Expr::Column(name),
            Token::LParen => {
                let e = self.parse_expr();
                self.advance(); // consume ')'
                e
            }
            Token::If => {
                self.advance(); // consume '('
                let left = self.parse_expr();
                let cmp_op = match self.advance() {
                    Token::Gt => CmpOp::Gt,
                    Token::Lt => CmpOp::Lt,
                    Token::Gte => CmpOp::Gte,
                    Token::Lte => CmpOp::Lte,
                    Token::EqEq => CmpOp::Eq,
                    Token::Neq => CmpOp::Neq,
                    _ => CmpOp::Gt, // fallback
                };
                let right = self.parse_expr();
                self.advance(); // consume ','
                let then_expr = self.parse_expr();
                self.advance(); // consume ','
                let else_expr = self.parse_expr();
                self.advance(); // consume ')'
                Expr::If {
                    cond: Box::new(Cond { left: Box::new(left), op: cmp_op, right: Box::new(right) }),
                    then_expr: Box::new(then_expr),
                    else_expr: Box::new(else_expr),
                }
            }
            Token::StartsWithKw => {
                self.advance(); // consume '('
                let column = match self.advance() {
                    Token::Ident(name) => name,
                    _ => String::new(),
                };
                self.advance(); // consume ','
                let prefix = match self.advance() {
                    Token::Str(s) => s,
                    Token::Ident(s) => s, // allow unquoted prefix as fallback
                    _ => String::new(),
                };
                self.advance(); // consume ')'
                Expr::StartsWith { column, prefix }
            }
            Token::EqualsKw => {
                self.advance(); // consume '('
                let column = match self.advance() {
                    Token::Ident(name) => name,
                    _ => String::new(),
                };
                self.advance(); // consume ','
                let value = match self.advance() {
                    Token::Str(s) => s,
                    Token::Ident(s) => s,
                    _ => String::new(),
                };
                self.advance(); // consume ')'
                Expr::Equals { column, value }
            }
            Token::FloorKw => {
                self.advance(); // consume '('
                let inner = self.parse_expr();
                self.advance(); // consume ')'
                Expr::Floor(Box::new(inner))
            }
            Token::IsNotNullKw => {
                self.advance(); // consume '('
                let column = match self.advance() {
                    Token::Ident(name) => name,
                    _ => String::new(),
                };
                self.advance(); // consume ')'
                Expr::IsNotNull { column }
            }
            Token::IsNullKw => {
                self.advance(); // consume '('
                let column = match self.advance() {
                    Token::Ident(name) => name,
                    _ => String::new(),
                };
                self.advance(); // consume ')'
                Expr::IsNull { column }
            }
            Token::IntKw => {
                self.advance(); // consume '('
                let inner = self.parse_expr();
                self.advance(); // consume ')'
                Expr::IntCast(Box::new(inner))
            }
            Token::PowKw => {
                self.advance(); // consume '('
                let base = self.parse_expr();
                self.advance(); // consume ','
                let exp = self.parse_expr();
                self.advance(); // consume ')'
                Expr::Pow { base: Box::new(base), exp: Box::new(exp) }
            }
            Token::Log10Kw => {
                self.advance(); // consume '('
                let inner = self.parse_expr();
                self.advance(); // consume ')'
                Expr::Log10(Box::new(inner))
            }
            Token::NullKw => {
                // NULL() — consume the empty parens if present.
                if matches!(self.peek(), Token::LParen) {
                    self.advance(); // consume '('
                    self.advance(); // consume ')'
                }
                Expr::Null
            }
            _ => Expr::Literal(0.0), // fallback for unexpected tokens
        }
    }
}

fn parse(input: &str) -> Expr {
    let tokens = tokenize(input);
    let mut parser = Parser::new(tokens);
    parser.parse_expr()
}

// ─── Row Evaluator ───

/// Column value resolver: O(1) HashMap-based column lookup.
///
/// Pre-resolves Arrow array downcasts at construction time to avoid
/// per-cell `as_any().downcast_ref()` in the hot loop.
struct ColumnResolver<'a> {
    /// Column name → index into `resolved` vec (O(1) AHash lookup — 3-5× faster than SipHash)
    index: AHashMap<&'a str, usize>,
    /// Pre-resolved column arrays
    resolved: Vec<ResolvedColumn<'a>>,
}

enum ResolvedColumn<'a> {
    F64(&'a Float64Array),
    /// Avro `float` inputs (read as f64).
    F32(&'a Float32Array),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    Utf8(&'a StringArray),
    Missing,
}

impl<'a> ColumnResolver<'a> {
    fn from_batch(batch: &'a RecordBatch) -> Self {
        let schema = batch.schema();
        let mut index = AHashMap::with_capacity(schema.fields().len());
        let mut resolved = Vec::with_capacity(schema.fields().len());
        for (i, field) in schema.fields().iter().enumerate() {
            let col = batch.column(i);
            let r = if let Some(f64_arr) = col.as_any().downcast_ref::<Float64Array>() {
                ResolvedColumn::F64(f64_arr)
            } else if let Some(f32_arr) = col.as_any().downcast_ref::<Float32Array>() {
                ResolvedColumn::F32(f32_arr)
            } else if let Some(i64_arr) = col.as_any().downcast_ref::<Int64Array>() {
                ResolvedColumn::I64(i64_arr)
            } else if let Some(i32_arr) = col.as_any().downcast_ref::<Int32Array>() {
                ResolvedColumn::I32(i32_arr)
            } else if let Some(utf8_arr) = col.as_any().downcast_ref::<StringArray>() {
                ResolvedColumn::Utf8(utf8_arr)
            } else {
                ResolvedColumn::Missing
            };
            // SAFETY: field name lifetime is tied to the batch schema (Arc)
            // which outlives the resolver
            index.insert(unsafe { &*(field.name().as_str() as *const str) }, i);
            resolved.push(r);
        }
        Self { index, resolved }
    }

    /// Add a Float64 computed column to the resolver (for chained expressions).
    fn add_f64_column(&mut self, name: &'a str, array: &'a Float64Array) {
        let idx = self.resolved.len();
        self.index.insert(name, idx);
        self.resolved.push(ResolvedColumn::F64(array));
    }

    /// Add an Int64 computed column to the resolver (for chained expressions).
    fn add_i64_column(&mut self, name: &'a str, array: &'a Int64Array) {
        let idx = self.resolved.len();
        self.index.insert(name, idx);
        self.resolved.push(ResolvedColumn::I64(array));
    }

    /// Add a Utf8 computed column to the resolver (for chained string expressions).
    fn add_str_column(&mut self, name: &'a str, array: &'a StringArray) {
        let idx = self.resolved.len();
        self.index.insert(name, idx);
        self.resolved.push(ResolvedColumn::Utf8(array));
    }

    /// Returns true if the named column is null at this row (string columns only).
    fn is_str_null(&self, name: &str, row: usize) -> bool {
        if let Some(&idx) = self.index.get(name) {
            if let ResolvedColumn::Utf8(arr) = &self.resolved[idx] {
                return arr.is_null(row);
            }
        }
        false
    }

    /// Returns true if the named column is null at this row (any column type).
    /// A column that is not present in the batch is treated as null (`Missing → true`).
    #[inline]
    fn is_null_at(&self, name: &str, row: usize) -> bool {
        match self.index.get(name) {
            Some(&idx) => match &self.resolved[idx] {
                ResolvedColumn::F64(arr) => arr.is_null(row),
                ResolvedColumn::F32(arr) => arr.is_null(row),
                ResolvedColumn::I64(arr) => arr.is_null(row),
                ResolvedColumn::I32(arr) => arr.is_null(row),
                ResolvedColumn::Utf8(arr) => arr.is_null(row),
                ResolvedColumn::Missing => true,
            },
            None => true,
        }
    }

    /// Return the Arrow DataType for a named column. O(1) via existing index.
    /// Returns Float64 for unknown columns (safe default for type inference).
    fn column_type(&self, name: &str) -> DataType {
        match self.index.get(name) {
            Some(&idx) => match &self.resolved[idx] {
                ResolvedColumn::F64(_) | ResolvedColumn::F32(_) => DataType::Float64,
                // Int32 promotes to Int64 — both are integer types
                ResolvedColumn::I64(_) | ResolvedColumn::I32(_) => DataType::Int64,
                ResolvedColumn::Utf8(_) => DataType::Utf8,
                ResolvedColumn::Missing => DataType::Float64,
            },
            None => DataType::Float64,
        }
    }

    #[inline]
    fn get(&self, name: &str, row: usize) -> f64 {
        match self.index.get(name) {
            Some(&idx) => match &self.resolved[idx] {
                ResolvedColumn::F64(arr) => if arr.is_null(row) { 0.0 } else { arr.value(row) },
                ResolvedColumn::F32(arr) => if arr.is_null(row) { 0.0 } else { arr.value(row) as f64 },
                ResolvedColumn::I64(arr) => if arr.is_null(row) { 0.0 } else { arr.value(row) as f64 },
                ResolvedColumn::I32(arr) => if arr.is_null(row) { 0.0 } else { arr.value(row) as f64 },
                ResolvedColumn::Utf8(arr) => if arr.is_null(row) { 0.0 } else { arr.value(row).parse::<f64>().unwrap_or(0.0) },
                ResolvedColumn::Missing => 0.0,
            },
            None => 0.0,
        }
    }

    #[inline]
    fn get_str(&self, name: &str, row: usize) -> &str {
        if let Some(&idx) = self.index.get(name) {
            if let ResolvedColumn::Utf8(arr) = &self.resolved[idx] {
                if !arr.is_null(row) {
                    return arr.value(row);
                }
            }
        }
        ""
    }
}

// ─── Type Inference ───

/// Infer the output DataType of an expression without evaluating it.
///
/// Called once per expression before the row loop — zero per-row cost.
/// Follows SQL semantics (Postgres/BigQuery compatible):
/// - Integer op integer → Int64
/// - Any float literal or float column → Float64
/// - Division → always Float64
/// - STARTSWITH → Float64 (returns 1.0/0.0)
/// - IF(cond, then, else) → Int64 iff both branches are Int64; Utf8 iff both are Utf8; else Float64
fn infer_type(expr: &Expr, resolver: &ColumnResolver) -> DataType {
    match expr {
        Expr::IntLiteral(_) => DataType::Int64,
        Expr::Literal(_) => DataType::Float64,
        Expr::StrLiteral(_) => DataType::Utf8,
        Expr::Column(name) => resolver.column_type(name),
        Expr::BinOp { op: Op::Div, .. } => DataType::Float64, // division always float
        Expr::BinOp { left, right, .. } => {
            if infer_type(left, resolver) == DataType::Int64
                && infer_type(right, resolver) == DataType::Int64
            {
                DataType::Int64
            } else {
                DataType::Float64
            }
        }
        Expr::If { then_expr, else_expr, .. } => {
            let then_type = infer_type(then_expr, resolver);
            let else_type = infer_type(else_expr, resolver);
            if then_type == DataType::Int64 && else_type == DataType::Int64 {
                DataType::Int64
            } else if then_type == DataType::Utf8 && else_type == DataType::Utf8 {
                DataType::Utf8
            } else {
                DataType::Float64
            }
        }
        Expr::StartsWith { .. } => DataType::Float64,
        // EQUALS returns 0 or 1 — integer, matching Flink's CASE WHEN = 1 semantics.
        // Propagates through MAX → SUM so ped count columns stay Int64 (= Avro `long`).
        Expr::Equals { .. } => DataType::Int64,
        Expr::Floor(inner) => infer_type(inner, resolver),
        Expr::IsNotNull { .. } | Expr::IsNull { .. } => DataType::Float64,
        // INT() always yields Int64 regardless of inner type.
        Expr::IntCast(_) => DataType::Int64,
        // POW / LOG10 are floating-point transcendental ops → Float64.
        // NULL() participates only in Float64 columns (its else-arm siblings are
        // numeric), so it infers Float64 too.
        Expr::Pow { .. } | Expr::Log10(_) | Expr::Null => DataType::Float64,
    }
}

/// Evaluate an expression for a single row.
/// Always returns f64 — the hot path is unchanged.
/// The builder type (Int64 vs Float64) is selected by `infer_type` before the loop.
#[inline]
fn eval(expr: &Expr, resolver: &ColumnResolver, row: usize) -> f64 {
    match expr {
        Expr::Literal(n) => *n,
        Expr::IntLiteral(n) => *n as f64,
        Expr::StrLiteral(_) => 0.0, // string literal has no numeric value
        Expr::Column(name) => resolver.get(name, row),
        Expr::BinOp { op, left, right } => {
            let l = eval(left, resolver, row);
            let r = eval(right, resolver, row);
            match op {
                Op::Add => l + r,
                Op::Sub => l - r,
                Op::Mul => l * r,
                Op::Div => if r != 0.0 { l / r } else { 0.0 },
            }
        }
        Expr::If { cond, then_expr, else_expr } => {
            if eval_cond(cond, resolver, row) {
                eval(then_expr, resolver, row)
            } else {
                eval(else_expr, resolver, row)
            }
        }
        Expr::StartsWith { column, prefix } => {
            if resolver.get_str(column, row).starts_with(prefix.as_str()) { 1.0 } else { 0.0 }
        }
        Expr::Equals { column, value } => {
            if resolver.get_str(column, row) == value.as_str() { 1.0 } else { 0.0 }
        }
        Expr::Floor(inner) => eval(inner, resolver, row).floor(),
        Expr::IsNotNull { column } => {
            if resolver.is_null_at(column, row) { 0.0 } else { 1.0 }
        }
        Expr::IsNull { column } => {
            if resolver.is_null_at(column, row) { 1.0 } else { 0.0 }
        }
        Expr::IntCast(inner) => eval(inner, resolver, row).trunc(),
        Expr::Pow { base, exp } => eval(base, resolver, row).powf(eval(exp, resolver, row)),
        // log10 of a non-positive value is NaN/-inf; clamp to 0.0 for the numeric
        // path. Genuine nullness (value <= 0) is surfaced via `eval_is_null` so
        // the Float64 builder emits a real Arrow null instead of this 0.0.
        Expr::Log10(inner) => {
            let v = eval(inner, resolver, row);
            if v > 0.0 { v.log10() } else { 0.0 }
        }
        // NULL() has no numeric value; nullness is surfaced via `eval_is_null`.
        Expr::Null => 0.0,
    }
}

/// Determine whether an expression evaluates to SQL NULL at a given row.
///
/// Kept separate from `eval` (which always returns f64) so the numeric hot path
/// is unchanged. Nullness propagates ONLY from an explicit `NULL()` (through the
/// taken IF branch and through arithmetic/POW operands) and from `LOG10` of a
/// non-positive value. Column references are NOT treated as null here — that
/// preserves the historical behavior (null columns read as 0.0) for every
/// expression that does not use `NULL()`/`LOG10`, so existing pipelines are
/// byte-for-byte unaffected.
#[inline]
fn eval_is_null(expr: &Expr, resolver: &ColumnResolver, row: usize) -> bool {
    match expr {
        Expr::Null => true,
        Expr::If { cond, then_expr, else_expr } => {
            if eval_cond(cond, resolver, row) {
                eval_is_null(then_expr, resolver, row)
            } else {
                eval_is_null(else_expr, resolver, row)
            }
        }
        Expr::BinOp { left, right, .. } => {
            eval_is_null(left, resolver, row) || eval_is_null(right, resolver, row)
        }
        Expr::Pow { base, exp } => {
            eval_is_null(base, resolver, row) || eval_is_null(exp, resolver, row)
        }
        Expr::Log10(inner) => {
            eval_is_null(inner, resolver, row) || eval(inner, resolver, row) <= 0.0
        }
        Expr::Floor(inner) | Expr::IntCast(inner) => eval_is_null(inner, resolver, row),
        _ => false,
    }
}

/// Evaluate a condition for a single row.
///
/// Detects string-typed operands via `infer_type` and uses lexicographic comparison
/// with SQL null semantics (null on either side → condition is false). Numeric
/// operands use the existing float comparison path.
fn eval_cond(cond: &Cond, resolver: &ColumnResolver, row: usize) -> bool {
    let left_is_str = matches!(infer_type(&cond.left, resolver), DataType::Utf8);
    let right_is_str = matches!(infer_type(&cond.right, resolver), DataType::Utf8);
    if left_is_str || right_is_str {
        // SQL null semantics: null on either side → condition is false.
        let l_null = if let Expr::Column(name) = cond.left.as_ref() {
            resolver.is_str_null(name, row)
        } else {
            false
        };
        let r_null = if let Expr::Column(name) = cond.right.as_ref() {
            resolver.is_str_null(name, row)
        } else {
            false
        };
        if l_null || r_null {
            return false;
        }
        let l = eval_str(&cond.left, resolver, row);
        let r = eval_str(&cond.right, resolver, row);
        match cond.op {
            CmpOp::Gt  => l > r,
            CmpOp::Lt  => l < r,
            CmpOp::Gte => l >= r,
            CmpOp::Lte => l <= r,
            CmpOp::Eq  => l == r,
            CmpOp::Neq => l != r,
        }
    } else {
        let l = eval(&cond.left, resolver, row);
        let r = eval(&cond.right, resolver, row);
        match cond.op {
            CmpOp::Gt  => l > r,
            CmpOp::Lt  => l < r,
            CmpOp::Gte => l >= r,
            CmpOp::Lte => l <= r,
            CmpOp::Eq  => (l - r).abs() < f64::EPSILON,
            CmpOp::Neq => (l - r).abs() >= f64::EPSILON,
        }
    }
}

/// Evaluate a string-valued expression for a single row.
///
/// Returns `""` for null or non-string expressions. Only `Column` and `If`
/// (with Utf8 branches) are meaningful — all other expressions return `""`.
fn eval_str<'a>(expr: &'a Expr, resolver: &'a ColumnResolver, row: usize) -> &'a str {
    match expr {
        Expr::StrLiteral(s) => s.as_str(),
        Expr::Column(name) => resolver.get_str(name, row),
        Expr::If { cond, then_expr, else_expr } => {
            if eval_cond(cond, resolver, row) {
                eval_str(then_expr, resolver, row)
            } else {
                eval_str(else_expr, resolver, row)
            }
        }
        _ => "",
    }
}

// ─── Public API ───

/// Apply post-aggregation expressions to a RecordBatch.
///
/// Output column types follow SQL semantics: integer-only expressions produce
/// Int64, expressions involving float literals or float columns produce Float64.
///
/// Expressions can reference any column in the input batch (aggregated columns,
/// joined columns, or previously-added post-agg columns in order).
///
/// Performance: resolver is built ONCE from the input batch. Type is inferred
/// ONCE per expression before the row loop. Each chained expression's output
/// is added to the resolver incrementally — no intermediate RecordBatch copies.
/// O(1) column lookup via HashMap.
pub fn apply_post_aggregation(
    batch: &RecordBatch,
    expressions: &[PostAggExpression],
) -> Result<RecordBatch, arrow::error::ArrowError> {
    if expressions.is_empty() {
        return Ok(batch.clone());
    }

    let num_rows = batch.num_rows();

    // Parse all expressions upfront — once per call, not per row
    let parsed: Vec<(String, Expr)> = expressions.iter().map(|e| {
        (e.column.clone(), parse(&e.expr))
    }).collect();

    // Build resolver ONCE from original batch — no per-expression RecordBatch rebuild
    let mut resolver = ColumnResolver::from_batch(batch);

    // Evaluate each expression, store results with their inferred type
    let mut new_arrays: Vec<(String, DataType, Arc<dyn Array>)> = Vec::with_capacity(parsed.len());

    for (col_name, expr) in &parsed {
        // Infer output type ONCE before the row loop — zero per-row overhead
        let output_type = infer_type(expr, &resolver);

        let arr: Arc<dyn Array> = match output_type {
            DataType::Int64 => {
                let mut builder = Int64Builder::with_capacity(num_rows);
                for row in 0..num_rows {
                    builder.append_value(eval(expr, &resolver, row) as i64);
                }
                Arc::new(builder.finish())
            }
            DataType::Utf8 => {
                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 32);
                for row in 0..num_rows {
                    let s = eval_str(expr, &resolver, row);
                    if s.is_empty() {
                        builder.append_null();
                    } else {
                        builder.append_value(s);
                    }
                }
                Arc::new(builder.finish())
            }
            _ => {
                let mut builder = Float64Builder::with_capacity(num_rows);
                for row in 0..num_rows {
                    // NULL() / LOG10(<=0) surface as genuine Arrow nulls; every
                    // other expression is non-null (eval_is_null → false) so this
                    // is behavior-preserving for existing pipelines.
                    if eval_is_null(expr, &resolver, row) {
                        builder.append_null();
                    } else {
                        builder.append_value(eval(expr, &resolver, row));
                    }
                }
                Arc::new(builder.finish())
            }
        };

        let name_ref: &str = unsafe { &*(col_name.as_str() as *const str) };
        match output_type {
            DataType::Int64 => {
                let i64_ref = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                let arr_ref: &Int64Array = unsafe { &*(i64_ref as *const Int64Array) };
                resolver.add_i64_column(name_ref, arr_ref);
            }
            DataType::Utf8 => {
                let str_ref = arr.as_any().downcast_ref::<StringArray>().unwrap();
                let arr_ref: &StringArray = unsafe { &*(str_ref as *const StringArray) };
                resolver.add_str_column(name_ref, arr_ref);
            }
            _ => {
                let f64_ref = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                let arr_ref: &Float64Array = unsafe { &*(f64_ref as *const Float64Array) };
                resolver.add_f64_column(name_ref, arr_ref);
            }
        }

        new_arrays.push((col_name.clone(), output_type, arr));
    }

    // Build final batch: original columns + new expression columns.
    // Replace existing columns if the expression's output name matches an existing
    // schema field (e.g. Avro default nulls being overwritten by a computed value).
    let n_orig = batch.num_columns();
    let mut schema_fields: Vec<Arc<Field>> = Vec::with_capacity(n_orig + new_arrays.len());
    schema_fields.extend(batch.schema().fields().iter().cloned());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(n_orig + new_arrays.len());
    columns.extend((0..n_orig).map(|i| batch.column(i).clone()));

    for (name, dt, arr) in new_arrays {
        if let Some(existing_idx) = schema_fields.iter().position(|f| f.name() == &name) {
            schema_fields[existing_idx] = Arc::new(Field::new(&name, dt, true));
            columns[existing_idx] = arr;
        } else {
            schema_fields.push(Arc::new(Field::new(&name, dt, true)));
            columns.push(arr);
        }
    }

    let final_schema = Arc::new(Schema::new(schema_fields));
    RecordBatch::try_new(final_schema, columns)
}

// ─── Tests ───

#[cfg(test)]
mod tests {
    use super::*;

    /// Float32 inputs (Avro `float`) read their values; they used to read as 0.
    #[test]
    fn test_float32_input_column() {
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = std::sync::Arc::new(Schema::new(vec![Field::new("alt_m", DataType::Float32, false)]));
        let batch = RecordBatch::try_new(schema, vec![std::sync::Arc::new(Float32Array::from(vec![150.0f32, 0.5]))]).unwrap();
        let exprs = vec![PostAggExpression { column: "alt_ft".into(), expr: "alt_m * 3.28084".into() }];
        let out = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = out.column(out.schema().index_of("alt_ft").unwrap()).as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((col.value(0) - 492.126).abs() < 1e-3 && (col.value(1) - 1.64042).abs() < 1e-4);
    }
    use arrow::datatypes::DataType;

    fn make_test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("fl_total_bytes", DataType::Int64, false),
            Field::new("fl_opp_bytes", DataType::Int64, false),
            Field::new("fl_non_infl_bytes", DataType::Int64, false),
            Field::new("fl_bits_per_sym", DataType::Float64, false),
        ]));

        let mut c1 = Int64Builder::new();
        let mut c2 = Int64Builder::new();
        let mut c3 = Int64Builder::new();
        let mut c4 = Float64Builder::new();

        // Row 0: 1000, 200, 100, 4.0
        c1.append_value(1000); c2.append_value(200); c3.append_value(100); c4.append_value(4.0);
        // Row 1: 5000, 500, 300, 0.0 (bits_per_sym=0 → div by zero case)
        c1.append_value(5000); c2.append_value(500); c3.append_value(300); c4.append_value(0.0);
        // Row 2: 3000, 100, 0, 8.0
        c1.append_value(3000); c2.append_value(100); c3.append_value(0); c4.append_value(8.0);

        RecordBatch::try_new(schema, vec![
            Arc::new(c1.finish()), Arc::new(c2.finish()),
            Arc::new(c3.finish()), Arc::new(c4.finish()),
        ]).unwrap()
    }

    // ── Step 1: Integer literal tokenization ──────────────────────────────────

    #[test]
    fn test_int_literal_vs_float_literal() {
        // Integer literals (no dot) → IntLiteral in AST
        let int_expr = parse("300");
        assert!(matches!(int_expr, Expr::IntLiteral(300)), "300 should parse as IntLiteral(300)");

        let int_expr2 = parse("1000000");
        assert!(matches!(int_expr2, Expr::IntLiteral(1000000)), "1000000 should parse as IntLiteral");

        // Float literals (with dot) → Literal(f64) in AST
        let float_expr = parse("300.0");
        assert!(matches!(float_expr, Expr::Literal(_)), "300.0 should parse as Literal");

        let float_expr2 = parse("8.0");
        assert!(matches!(float_expr2, Expr::Literal(_)), "8.0 should parse as Literal");

        // Zero is integer
        let zero = parse("0");
        assert!(matches!(zero, Expr::IntLiteral(0)), "0 should parse as IntLiteral(0)");

        // Negative integer
        let neg = parse("-1");
        assert!(matches!(neg, Expr::IntLiteral(-1)), "-1 should parse as IntLiteral(-1)");
    }

    // ── Step 2: Type inference rules ─────────────────────────────────────────

    #[test]
    fn test_infer_type_rules() {
        let batch = make_test_batch();
        let resolver = ColumnResolver::from_batch(&batch);

        // Integer column alone → Int64
        assert_eq!(infer_type(&parse("fl_total_bytes"), &resolver), DataType::Int64,
            "Int64 column reference should infer Int64");

        // Float column alone → Float64
        assert_eq!(infer_type(&parse("fl_bits_per_sym"), &resolver), DataType::Float64,
            "Float64 column reference should infer Float64");

        // Int64 + Int64 → Int64
        assert_eq!(infer_type(&parse("fl_total_bytes + fl_opp_bytes"), &resolver), DataType::Int64,
            "Int64 + Int64 should infer Int64");

        // Int64 - Int64 - Int64 → Int64
        assert_eq!(infer_type(&parse("fl_total_bytes - fl_opp_bytes - fl_non_infl_bytes"), &resolver), DataType::Int64,
            "Int64 - Int64 - Int64 should infer Int64");

        // Int64 * int literal → Int64
        assert_eq!(infer_type(&parse("fl_total_bytes * 8"), &resolver), DataType::Int64,
            "Int64 * integer literal should infer Int64");

        // Int64 * float literal → Float64
        assert_eq!(infer_type(&parse("fl_total_bytes * 8.0"), &resolver), DataType::Float64,
            "Int64 * float literal should infer Float64");

        // Division always Float64
        assert_eq!(infer_type(&parse("fl_total_bytes / fl_opp_bytes"), &resolver), DataType::Float64,
            "Division should always infer Float64");

        assert_eq!(infer_type(&parse("fl_total_bytes / 300"), &resolver), DataType::Float64,
            "Division by integer literal should still infer Float64");

        // IF with both Int64 branches → Int64
        assert_eq!(infer_type(&parse("IF(fl_bits_per_sym > 0, fl_total_bytes, 0)"), &resolver), DataType::Int64,
            "IF with both Int64 branches should infer Int64");

        // IF with float literal in else → Float64
        assert_eq!(infer_type(&parse("IF(fl_bits_per_sym > 0, fl_total_bytes, 0.0)"), &resolver), DataType::Float64,
            "IF with float literal in else should infer Float64");

        // IF with float then-branch → Float64
        assert_eq!(infer_type(&parse("IF(fl_bits_per_sym > 0, fl_total_bytes * 8.0 / fl_bits_per_sym, 0)"), &resolver), DataType::Float64,
            "IF with float then-branch should infer Float64");

        // STARTSWITH always Float64
        assert_eq!(infer_type(&parse("STARTSWITH(col, 'prefix')"), &resolver), DataType::Float64,
            "STARTSWITH should always infer Float64");

        // FLOOR inherits from inner
        assert_eq!(infer_type(&parse("FLOOR(fl_total_bytes)"), &resolver), DataType::Int64,
            "FLOOR of Int64 should infer Int64");
        assert_eq!(infer_type(&parse("FLOOR(fl_bits_per_sym)"), &resolver), DataType::Float64,
            "FLOOR of Float64 should infer Float64");

        // Integer literal alone → Int64
        assert_eq!(infer_type(&parse("0"), &resolver), DataType::Int64,
            "Integer literal 0 should infer Int64");
        assert_eq!(infer_type(&parse("1000000"), &resolver), DataType::Int64,
            "Large integer literal should infer Int64");

        // Float literal alone → Float64
        assert_eq!(infer_type(&parse("0.0"), &resolver), DataType::Float64,
            "Float literal 0.0 should infer Float64");

        // Mixed Int64 + Float64 column → Float64
        assert_eq!(infer_type(&parse("fl_total_bytes + fl_bits_per_sym"), &resolver), DataType::Float64,
            "Int64 + Float64 column should infer Float64");
    }

    // ── Step 3: Chained Int64 expressions ────────────────────────────────────

    #[test]
    fn test_chained_int64_expressions() {
        let batch = make_test_batch();
        let exprs = vec![
            PostAggExpression {
                column: "fl_non_opp_bytes".into(),
                // Int64 - Int64 → Int64
                expr: "fl_total_bytes - fl_opp_bytes".into(),
            },
            PostAggExpression {
                column: "fl_non_opp_plus_infl".into(),
                // Int64 (computed above) + Int64 → Int64
                expr: "fl_non_opp_bytes + fl_non_infl_bytes".into(),
            },
        ];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        assert_eq!(result.num_columns(), 6);

        // First expression: Int64
        let schema = result.schema();
        let f = schema.field_with_name("fl_non_opp_bytes").unwrap();
        assert_eq!(*f.data_type(), DataType::Int64, "fl_non_opp_bytes should be Int64");
        let col = result.column_by_name("fl_non_opp_bytes").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(col.value(0), 800);  // 1000 - 200
        assert_eq!(col.value(1), 4500); // 5000 - 500
        assert_eq!(col.value(2), 2900); // 3000 - 100

        // Second expression references first: also Int64
        let f2 = schema.field_with_name("fl_non_opp_plus_infl").unwrap();
        assert_eq!(*f2.data_type(), DataType::Int64, "chained Int64 expression should be Int64");
        let col2 = result.column_by_name("fl_non_opp_plus_infl").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(col2.value(0), 900);  // 800 + 100
        assert_eq!(col2.value(1), 4800); // 4500 + 300
        assert_eq!(col2.value(2), 2900); // 2900 + 0
    }

    // ── Step 4: End-to-end type preservation ─────────────────────────────────

    #[test]
    fn test_int64_preservation_if_expr() {
        // The level2-active-ped-count pattern: IF(flag > 0, int64_col, 0)
        // Both branches are Int64 → output must be Int64
        let batch = make_test_batch();
        let exprs = vec![PostAggExpression {
            column: "video_incoming".into(),
            expr: "IF(fl_bits_per_sym > 0, fl_total_bytes, 0)".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();

        let schema = result.schema();
        let field = schema.field_with_name("video_incoming").unwrap();
        assert_eq!(*field.data_type(), DataType::Int64,
            "IF(cond, Int64_col, 0) should produce Int64, not Float64");

        let col = result.column_by_name("video_incoming").unwrap()
            .as_any().downcast_ref::<Int64Array>()
            .expect("column must be Int64Array");
        assert_eq!(col.value(0), 1000); // bits_per_sym=4.0 > 0 → fl_total_bytes
        assert_eq!(col.value(1), 0);    // bits_per_sym=0.0 → else branch = 0
        assert_eq!(col.value(2), 3000); // bits_per_sym=8.0 > 0 → fl_total_bytes
    }

    #[test]
    fn test_int_arithmetic_preserves_int64() {
        let batch = make_test_batch();
        let exprs = vec![PostAggExpression {
            column: "delta".into(),
            expr: "fl_total_bytes - fl_opp_bytes - fl_non_infl_bytes".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();

        let schema = result.schema();
        let field = schema.field_with_name("delta").unwrap();
        assert_eq!(*field.data_type(), DataType::Int64,
            "Int64 - Int64 - Int64 should produce Int64");

        let col = result.column_by_name("delta").unwrap()
            .as_any().downcast_ref::<Int64Array>()
            .expect("column must be Int64Array");
        assert_eq!(col.value(0), 700);  // 1000 - 200 - 100
        assert_eq!(col.value(1), 4200); // 5000 - 500 - 300
        assert_eq!(col.value(2), 2900); // 3000 - 100 - 0
    }

    #[test]
    fn test_float_literal_forces_float64_output() {
        let batch = make_test_batch();
        let exprs = vec![PostAggExpression {
            column: "mbps".into(),
            expr: "fl_total_bytes * 8.0 / 300 / 1000000".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();

        let schema = result.schema();
        let field = schema.field_with_name("mbps").unwrap();
        assert_eq!(*field.data_type(), DataType::Float64,
            "Expression with float literal 8.0 should produce Float64");

        let col = result.column_by_name("mbps").unwrap()
            .as_any().downcast_ref::<Float64Array>()
            .expect("column must be Float64Array");
        assert!((col.value(0) - 1000.0 * 8.0 / 300.0 / 1000000.0).abs() < 1e-10);
    }

    #[test]
    fn test_mixed_int_float_column_produces_float64() {
        let batch = make_test_batch();
        let exprs = vec![PostAggExpression {
            column: "mixed".into(),
            expr: "fl_total_bytes + fl_bits_per_sym".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();

        let schema = result.schema();
        let field = schema.field_with_name("mixed").unwrap();
        assert_eq!(*field.data_type(), DataType::Float64,
            "Int64 + Float64 column should produce Float64");
        let col = result.column_by_name("mixed").unwrap()
            .as_any().downcast_ref::<Float64Array>()
            .expect("column must be Float64Array");
        assert_eq!(col.value(0), 1004.0); // 1000 + 4.0
    }

    // ── EQUALS exact string match ─────────────────────────────────────────────

    fn make_string_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("service_middle",   DataType::Utf8, true),
            Field::new("service_specific", DataType::Utf8, true),
            Field::new("incoming_octets",  DataType::Int64, false),
        ]));
        let svc_middle = arrow::array::StringArray::from(vec![
            Some("Video"), Some("Audio"), Some("Video"), Some("Video"), Some("Gaming"),
        ]);
        let svc_specific = arrow::array::StringArray::from(vec![
            Some("TikTok"), Some("Spotify"), Some("Snapchat"), Some("Snapchat Video"), Some("Chess"),
        ]);
        let mut octets = Int64Builder::new();
        for v in [1000_i64, 2000, 3000, 4000, 5000] { octets.append_value(v); }
        RecordBatch::try_new(schema, vec![
            Arc::new(svc_middle), Arc::new(svc_specific), Arc::new(octets.finish()),
        ]).unwrap()
    }

    #[test]
    fn test_equals_exact_match() {
        let batch = make_string_batch();
        let exprs = vec![PostAggExpression {
            column: "is_video".into(),
            expr: "EQUALS(service_middle, 'Video')".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        // EQUALS returns Int64 (0 or 1), matching Flink's CASE WHEN = 1 semantics.
        let schema = result.schema();
        let field = schema.field_with_name("is_video").unwrap();
        assert_eq!(*field.data_type(), DataType::Int64, "EQUALS should produce Int64");
        let col = result.column_by_name("is_video").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(col.value(0), 1, "Video → 1");
        assert_eq!(col.value(1), 0, "Audio → 0 (not Video)");
        assert_eq!(col.value(2), 1, "Video → 1");
        assert_eq!(col.value(3), 1, "Video → 1");
        assert_eq!(col.value(4), 0, "Gaming → 0");
    }

    #[test]
    fn test_equals_does_not_match_prefix() {
        // EQUALS must NOT match partial strings — unlike STARTSWITH.
        // Returns Int64 (0 or 1) not Float64 (0.0 or 1.0).
        let schema = Arc::new(Schema::new(vec![
            Field::new("col", DataType::Utf8, true),
        ]));
        let arr = arrow::array::StringArray::from(vec![
            Some("Video"), Some("VideoConference"), Some("Vid"),
        ]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();
        let exprs = vec![PostAggExpression {
            column: "exact".into(),
            expr: "EQUALS(col, 'Video')".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column_by_name("exact").unwrap()
            .as_any().downcast_ref::<Int64Array>()
            .expect("EQUALS must produce Int64Array");
        assert_eq!(col.value(0), 1, "exact 'Video' → 1");
        assert_eq!(col.value(1), 0, "'VideoConference' must NOT match — not exact");
        assert_eq!(col.value(2), 0, "'Vid' must NOT match — not exact");
    }

    // ── String IF — the root cause of the CAW one-null-record bug ────────────

    fn make_carrier_batch() -> RecordBatch {
        // Simulates the TAW loopback batch consumed by carrier-average-weight:
        // bsid and ndr_carrier_id are Utf8 strings decoded from Avro.
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid",           DataType::Utf8, true),
            Field::new("ndr_carrier_id", DataType::Utf8, true),
            Field::new("fl_total_bytes", DataType::Int64, false),
        ]));
        let bsid = StringArray::from(vec![
            Some("carrier-A"),   // row 0: no NDR override (same)
            Some("carrier-A"),   // row 1: NDR override → different carrier
            Some("carrier-B"),   // row 2: NDR is null → use bsid
            Some("carrier-C"),   // row 3: NDR same as bsid
        ]);
        let ndr = StringArray::from(vec![
            Some("carrier-A"),   // same → use bsid
            Some("carrier-X"),   // different → use ndr_carrier_id
            None::<&str>,        // null → use bsid (SQL null semantics)
            Some("carrier-C"),   // same → use bsid
        ]);
        let bytes = Int64Array::from(vec![100_i64, 200, 300, 400]);
        RecordBatch::try_new(schema, vec![
            Arc::new(bsid), Arc::new(ndr), Arc::new(bytes),
        ]).unwrap()
    }

    #[test]
    fn test_string_if_infers_utf8() {
        let batch = make_carrier_batch();
        let resolver = ColumnResolver::from_batch(&batch);
        let expr = parse("IF(ndr_carrier_id != bsid, ndr_carrier_id, bsid)");
        assert_eq!(infer_type(&expr, &resolver), DataType::Utf8,
            "IF with both Utf8 branches must infer DataType::Utf8");
    }

    #[test]
    fn test_string_if_produces_string_array() {
        let batch = make_carrier_batch();
        let exprs = vec![PostAggExpression {
            column: "latest_bsid".into(),
            expr: "IF(ndr_carrier_id != bsid, ndr_carrier_id, bsid)".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();

        let schema = result.schema();
        let field = schema.field_with_name("latest_bsid").unwrap();
        assert_eq!(*field.data_type(), DataType::Utf8,
            "latest_bsid output must be DataType::Utf8, not Float64");

        let col = result.column_by_name("latest_bsid").unwrap()
            .as_any().downcast_ref::<StringArray>()
            .expect("latest_bsid must be a StringArray");

        // row 0: ndr == bsid → else branch → bsid = "carrier-A"
        assert_eq!(col.value(0), "carrier-A");
        // row 1: ndr != bsid → then branch → ndr = "carrier-X"
        assert_eq!(col.value(1), "carrier-X");
        // row 2: ndr is null → condition false (null semantics) → bsid = "carrier-B"
        assert_eq!(col.value(2), "carrier-B");
        // row 3: ndr == bsid → else branch → bsid = "carrier-C"
        assert_eq!(col.value(3), "carrier-C");
    }

    #[test]
    fn test_string_if_null_ndr_uses_bsid() {
        // Null ndr_carrier_id must NOT satisfy != (SQL null semantics).
        // Before this fix, get_str returned "" which compared as "" != "carrier-B" → true,
        // causing the IF to take the then-branch and return "" (null) instead of bsid.
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid",           DataType::Utf8, true),
            Field::new("ndr_carrier_id", DataType::Utf8, true),
        ]));
        let bsid = StringArray::from(vec![Some("carrier-B")]);
        let ndr  = StringArray::from(vec![None::<&str>]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(bsid), Arc::new(ndr)]).unwrap();

        let exprs = vec![PostAggExpression {
            column: "latest_bsid".into(),
            expr: "IF(ndr_carrier_id != bsid, ndr_carrier_id, bsid)".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column_by_name("latest_bsid").unwrap()
            .as_any().downcast_ref::<StringArray>().unwrap();
        assert!(!col.is_null(0), "latest_bsid must not be null when ndr is null");
        assert_eq!(col.value(0), "carrier-B", "null ndr must fall back to bsid");
    }

    #[test]
    fn test_string_if_chained_with_numeric() {
        // String IF result can be used downstream in another expression (chaining).
        let batch = make_carrier_batch();
        let exprs = vec![
            PostAggExpression {
                column: "latest_bsid".into(),
                expr: "IF(ndr_carrier_id != bsid, ndr_carrier_id, bsid)".into(),
            },
            // A second expression that references the computed string column via get_str
            // (EQUALS is the built-in string equality check, returns Int64 0/1)
            PostAggExpression {
                column: "is_carrier_x".into(),
                expr: "EQUALS(latest_bsid, 'carrier-X')".into(),
            },
        ];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column_by_name("is_carrier_x").unwrap()
            .as_any().downcast_ref::<Int64Array>()
            .expect("is_carrier_x must be Int64 (EQUALS returns 0 or 1)");
        assert_eq!(col.value(0), 0, "carrier-A is not carrier-X");
        assert_eq!(col.value(1), 1, "carrier-X matches");
        assert_eq!(col.value(2), 0, "carrier-B is not carrier-X");
        assert_eq!(col.value(3), 0, "carrier-C is not carrier-X");
    }

    #[test]
    fn test_service_categorization_matches_flink_semantics() {
        // Validates the full is_video / is_sfv / is_lfv logic against the Flink SQL.
        //
        // Flink:
        //   is_video = service_middle = 'Video'
        //   is_sfv   = service_middle = 'Video' AND service_specific IN ('Facebook video','TikTok','Snapchat','Snapchat Video','X video')
        //   is_lfv   = service_middle = 'Video' AND service_specific NOT IN (...)
        //   is_audio = service_middle = 'Audio'
        let batch = make_string_batch();
        // Rows: [Video/TikTok, Audio/Spotify, Video/Snapchat, Video/Snapchat Video, Gaming/Chess]
        let exprs = vec![
            PostAggExpression { column: "is_video".into(),
                expr: "EQUALS(service_middle, 'Video')".into() },
            PostAggExpression { column: "is_audio".into(),
                expr: "EQUALS(service_middle, 'Audio')".into() },
            PostAggExpression { column: "is_sfv_tiktok".into(),
                expr: "IF(is_video > 0, EQUALS(service_specific, 'TikTok'), 0)".into() },
            PostAggExpression { column: "is_sfv_snapchat".into(),
                expr: "IF(is_video > 0, EQUALS(service_specific, 'Snapchat'), 0)".into() },
            PostAggExpression { column: "is_sfv_snapchat_video".into(),
                expr: "IF(is_video > 0, EQUALS(service_specific, 'Snapchat Video'), 0)".into() },
            PostAggExpression { column: "is_short_format_video".into(),
                expr: "IF(is_sfv_tiktok + is_sfv_snapchat + is_sfv_snapchat_video > 0, 1, 0)".into() },
            PostAggExpression { column: "is_long_format_video".into(),
                expr: "IF(is_video > 0, IF(is_short_format_video = 0, 1, 0), 0)".into() },
        ];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();

        // get() handles both Float64 (EQUALS/STARTSWITH) and Int64 (IF with integer literals).
        // IF(cond, 1, 0) correctly infers Int64 via our type-preserving evaluator.
        let get = |name: &str, row: usize| -> f64 {
            let idx = result.schema().index_of(name)
                .unwrap_or_else(|_| panic!("column '{}' not found", name));
            let col = result.column(idx);
            if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                a.value(row)
            } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                a.value(row) as f64
            } else {
                panic!("column '{}' is neither Float64 nor Int64", name)
            }
        };

        // Row 0: Video/TikTok → is_video=1, is_sfv=1, is_lfv=0, is_audio=0
        assert_eq!(get("is_video", 0), 1.0);
        assert_eq!(get("is_audio", 0), 0.0);
        assert_eq!(get("is_short_format_video", 0), 1.0, "TikTok is SFV");
        assert_eq!(get("is_long_format_video", 0), 0.0, "TikTok is not LFV");

        // Row 1: Audio/Spotify → is_video=0, is_sfv=0, is_lfv=0, is_audio=1
        assert_eq!(get("is_video", 1), 0.0);
        assert_eq!(get("is_audio", 1), 1.0);
        assert_eq!(get("is_short_format_video", 1), 0.0);
        assert_eq!(get("is_long_format_video", 1), 0.0);

        // Row 2: Video/Snapchat → is_video=1, is_sfv=1 ('Snapchat' is in the IN list), is_lfv=0
        assert_eq!(get("is_video", 2), 1.0);
        assert_eq!(get("is_short_format_video", 2), 1.0, "Snapchat is SFV");
        assert_eq!(get("is_long_format_video", 2), 0.0);

        // Row 3: Video/Snapchat Video → is_video=1, is_sfv=1 ('Snapchat Video' is in the IN list), is_lfv=0
        assert_eq!(get("is_video", 3), 1.0);
        assert_eq!(get("is_short_format_video", 3), 1.0, "Snapchat Video is SFV");
        assert_eq!(get("is_long_format_video", 3), 0.0);

        // Row 4: Gaming/Chess → everything 0
        assert_eq!(get("is_video", 4), 0.0);
        assert_eq!(get("is_audio", 4), 0.0);
        assert_eq!(get("is_short_format_video", 4), 0.0);
        assert_eq!(get("is_long_format_video", 4), 0.0);
    }

    // ── Updated existing tests (behavior-correct changes) ────────────────────

    #[test]
    fn test_simple_subtraction() {
        // Int64 - Int64 - Int64 now correctly produces Int64 (not Float64)
        let batch = make_test_batch();
        let exprs = vec![PostAggExpression {
            column: "fl_non_opp_bytes".into(),
            expr: "fl_total_bytes - fl_opp_bytes - fl_non_infl_bytes".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        assert_eq!(result.num_columns(), 5);
        let col = result.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(col.value(0), 700);  // 1000 - 200 - 100
        assert_eq!(col.value(1), 4200); // 5000 - 500 - 300
        assert_eq!(col.value(2), 2900); // 3000 - 100 - 0
    }

    #[test]
    fn test_multiplication_division() {
        // Float literal 8.0 forces Float64 — behavior unchanged
        let batch = make_test_batch();
        let exprs = vec![PostAggExpression {
            column: "fl_mbps".into(),
            expr: "fl_total_bytes * 8.0 / 300 / 1000000".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column(4).as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((col.value(0) - 1000.0 * 8.0 / 300.0 / 1000000.0).abs() < 1e-10);
    }

    #[test]
    fn test_if_conditional() {
        // Float literal 8.0 in then-branch forces Float64 — behavior unchanged
        let batch = make_test_batch();
        let exprs = vec![PostAggExpression {
            column: "fl_sym".into(),
            expr: "IF(fl_bits_per_sym > 0, fl_total_bytes * 8.0 / fl_bits_per_sym, 0)".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column(4).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(col.value(0), 2000.0);
        assert_eq!(col.value(1), 0.0);
        assert_eq!(col.value(2), 3000.0);
    }

    #[test]
    fn test_chained_expressions() {
        // First expression: Int64 - Int64 → now Int64 (corrected)
        // Second expression: Int64 * float_literal → Float64 (unchanged)
        let batch = make_test_batch();
        let exprs = vec![
            PostAggExpression {
                column: "fl_non_opp_bytes".into(),
                expr: "fl_total_bytes - fl_opp_bytes".into(),
            },
            PostAggExpression {
                column: "fl_non_opp_mbps".into(),
                expr: "fl_non_opp_bytes * 8.0 / 300 / 1000000".into(),
            },
        ];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        assert_eq!(result.num_columns(), 6);
        // First column: Int64
        let bytes_col = result.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(bytes_col.value(0), 800); // 1000 - 200
        // Second column: Float64 (8.0 literal forces it)
        let mbps_col = result.column(5).as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((mbps_col.value(0) - 800.0 * 8.0 / 300.0 / 1000000.0).abs() < 1e-10);
    }

    // ── POW / LOG10 / NULL — SINR dB↔linear conversion ───────────────────────

    #[test]
    fn test_pow_log10_null_parse() {
        // Before the fix these tokenized as bare column refs and silently became
        // Expr::Column("POW"/"LOG10"/"NULL") → 0.0 at eval time.
        assert!(matches!(parse("POW(10, x / 10)"), Expr::Pow { .. }),
            "POW(...) must parse to Expr::Pow, not Expr::Column");
        assert!(matches!(parse("LOG10(y)"), Expr::Log10(_)),
            "LOG10(...) must parse to Expr::Log10, not Expr::Column");
        assert!(matches!(parse("NULL()"), Expr::Null),
            "NULL() must parse to Expr::Null, not Expr::Column");
        // `10 * LOG10(y)` — the linear→dB form.
        assert!(matches!(parse("10 * LOG10(y)"), Expr::BinOp { op: Op::Mul, .. }),
            "10 * LOG10(y) must parse as multiplication of LOG10");
    }

    fn make_sinr_batch() -> RecordBatch {
        // `sinr` in dB. Row 3 is null (no SINR reported for that record).
        let schema = Arc::new(Schema::new(vec![
            Field::new("sinr", DataType::Float64, true),
        ]));
        let sinr = Float64Array::from(vec![Some(10.0), Some(20.0), Some(0.0), None]);
        RecordBatch::try_new(schema, vec![Arc::new(sinr)]).unwrap()
    }

    #[test]
    fn test_sinr_db_to_linear() {
        // Stage 6c: sinr_linear = IF(IS_NOT_NULL(sinr) > 0, POW(10, sinr / 10), NULL())
        let batch = make_sinr_batch();
        let exprs = vec![PostAggExpression {
            column: "sinr_linear".into(),
            expr: "IF(IS_NOT_NULL(sinr) > 0, POW(10, sinr / 10), NULL())".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column_by_name("sinr_linear").unwrap()
            .as_any().downcast_ref::<Float64Array>()
            .expect("sinr_linear must be Float64");
        assert!((col.value(0) - 10.0).abs() < 1e-9, "10 dB → 10 linear (was 0.0 pre-fix)");
        assert!((col.value(1) - 100.0).abs() < 1e-9, "20 dB → 100 linear");
        assert!((col.value(2) - 1.0).abs() < 1e-9, "0 dB → 1 linear");
        assert!(col.is_null(3), "null sinr → NULL() → genuine Arrow null");
    }

    #[test]
    fn test_sinr_linear_to_db_roundtrip() {
        // Full roundtrip: dB → linear → dB must be identity for populated rows.
        let batch = make_sinr_batch();
        let exprs = vec![
            PostAggExpression {
                column: "sinr_linear".into(),
                expr: "IF(IS_NOT_NULL(sinr) > 0, POW(10, sinr / 10), NULL())".into(),
            },
            PostAggExpression {
                column: "sinr_db".into(),
                expr: "IF(sinr_linear > 0, 10 * LOG10(sinr_linear), NULL())".into(),
            },
        ];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column_by_name("sinr_db").unwrap()
            .as_any().downcast_ref::<Float64Array>()
            .expect("sinr_db must be Float64");
        assert!((col.value(0) - 10.0).abs() < 1e-9, "roundtrip 10 dB");
        assert!((col.value(1) - 20.0).abs() < 1e-9, "roundtrip 20 dB");
        assert!((col.value(2) - 0.0).abs() < 1e-9, "roundtrip 0 dB");
        // Row 3: sinr_linear is null → read as 0.0 → 0.0 > 0 is false → NULL().
        assert!(col.is_null(3), "null-linear row back-converts to null, not 0.0");
    }

    #[test]
    fn test_log10_nonpositive_is_null() {
        // LOG10 of <= 0 has no real value → genuine null (not -inf / 0.0).
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Float64, true),
        ]));
        let v = Float64Array::from(vec![Some(100.0), Some(0.0), Some(-5.0)]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(v)]).unwrap();
        let exprs = vec![PostAggExpression {
            column: "log".into(),
            expr: "LOG10(v)".into(),
        }];
        let result = apply_post_aggregation(&batch, &exprs).unwrap();
        let col = result.column_by_name("log").unwrap()
            .as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((col.value(0) - 2.0).abs() < 1e-9, "LOG10(100) = 2");
        assert!(col.is_null(1), "LOG10(0) → null");
        assert!(col.is_null(2), "LOG10(-5) → null");
    }
}
