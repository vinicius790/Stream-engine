//! Industrial SQL Lexer, Parser, AST, and Semantic Analyzer for StreamEngine.
//!
//! Provides production-grade lexing, recursive-descent parsing with operator precedence,
//! streaming window extraction (`TUMBLE`), rich expression desugaring (`BETWEEN`, `IN`, `CASE WHEN`, `COALESCE`),
//! compilation to `LogicalPlan`, and catalog-backed semantic validation.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

use crate::sql::expr::{Datum, Expr};
use crate::sql::optimizer::LogicalPlan;

// ============================================================================
// 1. Tokens and Lexical Analysis
// ============================================================================

/// Represents lexical tokens recognized in streaming SQL statements.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SqlToken {
    // Keywords
    Select,
    From,
    Where,
    GroupBy,
    Group,
    By,
    Having,
    OrderBy,
    Order,
    Asc,
    Desc,
    Limit,
    As,
    And,
    Or,
    Not,
    Case,
    When,
    Then,
    Else,
    End,
    Coalesce,
    Is,
    Null,
    Between,
    In,
    Tumble,
    Descriptor,
    Interval,
    Second,
    Seconds,
    Minute,
    Minutes,
    Hour,
    Hours,
    Upper,
    Lower,
    Abs,

    // Identifiers and Literals
    Identifier(String),
    StringLiteral(String),
    Number(f64),
    Boolean(bool),

    // Symbols and Operators
    Comma,
    Semicolon,
    LParen,
    RParen,
    Plus,
    Minus,
    Star,
    Slash,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    Eof,
}

/// Tokenizes an input SQL string into a vector of [`SqlToken`]s.
pub fn tokenize_sql(sql: &str) -> Result<Vec<SqlToken>, String> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = sql.chars().collect();
    let len = chars.len();
    let mut i = 0;

    while i < len {
        let ch = chars[i];

        // 1. Skip whitespace
        if ch.is_whitespace() {
            i += 1;
            continue;
        }

        // 2. Skip single-line comments (-- ...)
        if ch == '-' && i + 1 < len && chars[i + 1] == '-' {
            i += 2;
            while i < len && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }

        // 3. Skip multi-line comments (/* ... */)
        if ch == '/' && i + 1 < len && chars[i + 1] == '*' {
            i += 2;
            let mut closed = false;
            while i + 1 < len {
                if chars[i] == '*' && chars[i + 1] == '/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("Unterminated /* comment */ in SQL".to_string());
            }
            continue;
        }

        // 4. String literals ('...' or "...")
        if ch == '\'' || ch == '"' {
            let quote = ch;
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < len {
                if chars[i] == quote {
                    // Check for escaped quote ('')
                    if i + 1 < len && chars[i + 1] == quote {
                        s.push(quote);
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err(format!("Unclosed string literal starting with {}", quote));
            }
            tokens.push(SqlToken::StringLiteral(s));
            continue;
        }

        // 5. Numeric literals
        if ch.is_ascii_digit() || (ch == '.' && i + 1 < len && chars[i + 1].is_ascii_digit()) {
            let start = i;
            let mut has_dot = ch == '.';
            i += 1;
            while i < len && (chars[i].is_ascii_digit() || (chars[i] == '.' && !has_dot)) {
                if chars[i] == '.' {
                    has_dot = true;
                }
                i += 1;
            }
            let raw: String = chars[start..i].iter().collect();
            let val = raw
                .parse::<f64>()
                .map_err(|e| format!("Invalid number '{}': {}", raw, e))?;
            tokens.push(SqlToken::Number(val));
            continue;
        }

        // 6. Multi-character operators and symbols
        if ch == '!' && i + 1 < len && chars[i + 1] == '=' {
            tokens.push(SqlToken::Neq);
            i += 2;
            continue;
        }
        if ch == '<' && i + 1 < len && chars[i + 1] == '>' {
            tokens.push(SqlToken::Neq);
            i += 2;
            continue;
        }
        if ch == '<' && i + 1 < len && chars[i + 1] == '=' {
            tokens.push(SqlToken::Lte);
            i += 2;
            continue;
        }
        if ch == '>' && i + 1 < len && chars[i + 1] == '=' {
            tokens.push(SqlToken::Gte);
            i += 2;
            continue;
        }

        // 7. Single-character punctuation and operators
        match ch {
            ',' => {
                tokens.push(SqlToken::Comma);
                i += 1;
                continue;
            }
            ';' => {
                tokens.push(SqlToken::Semicolon);
                i += 1;
                continue;
            }
            '(' => {
                tokens.push(SqlToken::LParen);
                i += 1;
                continue;
            }
            ')' => {
                tokens.push(SqlToken::RParen);
                i += 1;
                continue;
            }
            '+' => {
                tokens.push(SqlToken::Plus);
                i += 1;
                continue;
            }
            '-' => {
                tokens.push(SqlToken::Minus);
                i += 1;
                continue;
            }
            '*' => {
                tokens.push(SqlToken::Star);
                i += 1;
                continue;
            }
            '/' => {
                tokens.push(SqlToken::Slash);
                i += 1;
                continue;
            }
            '=' => {
                tokens.push(SqlToken::Eq);
                i += 1;
                continue;
            }
            '<' => {
                tokens.push(SqlToken::Lt);
                i += 1;
                continue;
            }
            '>' => {
                tokens.push(SqlToken::Gt);
                i += 1;
                continue;
            }
            _ => {}
        }

        // 8. Identifiers and keywords
        if ch.is_alphabetic() || ch == '_' {
            let start = i;
            while i < len && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            let upper = word.to_ascii_uppercase();

            let token = match upper.as_str() {
                "SELECT" => SqlToken::Select,
                "FROM" => SqlToken::From,
                "WHERE" => SqlToken::Where,
                "GROUP" => {
                    // Peek ahead to detect GROUP BY composite token
                    let mut lookahead = i;
                    while lookahead < len && chars[lookahead].is_whitespace() {
                        lookahead += 1;
                    }
                    if lookahead + 2 <= len {
                        let candidate: String = chars[lookahead..lookahead + 2].iter().collect();
                        if candidate.eq_ignore_ascii_case("BY") {
                            // Check boundary
                            let end_pos = lookahead + 2;
                            if end_pos >= len || !chars[end_pos].is_alphanumeric() {
                                i = end_pos;
                                SqlToken::GroupBy
                            } else {
                                SqlToken::Group
                            }
                        } else {
                            SqlToken::Group
                        }
                    } else {
                        SqlToken::Group
                    }
                }
                "BY" => SqlToken::By,
                "HAVING" => SqlToken::Having,
                "ORDER" => {
                    // Peek ahead to detect ORDER BY composite token
                    let mut lookahead = i;
                    while lookahead < len && chars[lookahead].is_whitespace() {
                        lookahead += 1;
                    }
                    if lookahead + 2 <= len {
                        let candidate: String = chars[lookahead..lookahead + 2].iter().collect();
                        if candidate.eq_ignore_ascii_case("BY") {
                            let end_pos = lookahead + 2;
                            if end_pos >= len || !chars[end_pos].is_alphanumeric() {
                                i = end_pos;
                                SqlToken::OrderBy
                            } else {
                                SqlToken::Order
                            }
                        } else {
                            SqlToken::Order
                        }
                    } else {
                        SqlToken::Order
                    }
                }
                "ASC" => SqlToken::Asc,
                "DESC" => SqlToken::Desc,
                "LIMIT" => SqlToken::Limit,
                "AS" => SqlToken::As,
                "AND" => SqlToken::And,
                "OR" => SqlToken::Or,
                "NOT" => SqlToken::Not,
                "CASE" => SqlToken::Case,
                "WHEN" => SqlToken::When,
                "THEN" => SqlToken::Then,
                "ELSE" => SqlToken::Else,
                "END" => SqlToken::End,
                "COALESCE" => SqlToken::Coalesce,
                "IS" => SqlToken::Is,
                "NULL" => SqlToken::Null,
                "BETWEEN" => SqlToken::Between,
                "IN" => SqlToken::In,
                "TUMBLE" => SqlToken::Tumble,
                "DESCRIPTOR" => SqlToken::Descriptor,
                "INTERVAL" => SqlToken::Interval,
                "SECOND" => SqlToken::Second,
                "SECONDS" => SqlToken::Seconds,
                "MINUTE" => SqlToken::Minute,
                "MINUTES" => SqlToken::Minutes,
                "HOUR" => SqlToken::Hour,
                "HOURS" => SqlToken::Hours,
                "UPPER" => SqlToken::Upper,
                "LOWER" => SqlToken::Lower,
                "ABS" => SqlToken::Abs,
                "TRUE" => SqlToken::Boolean(true),
                "FALSE" => SqlToken::Boolean(false),
                _ => SqlToken::Identifier(word),
            };
            tokens.push(token);
            continue;
        }

        return Err(format!("Unexpected character '{}' at index {}", ch, i));
    }

    tokens.push(SqlToken::Eof);
    Ok(tokens)
}

// ============================================================================
// 2. Abstract Syntax Tree (AST) & Query Structures
// ============================================================================

/// Backwards-compatible representation of a parsed streaming query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParsedQuery {
    pub select: Vec<String>,
    pub from: String,
    pub where_clause: Option<Expr>,
    pub window_ms: Option<u64>,
    pub group_by: Vec<String>,
    pub limit: Option<usize>,
}

/// An individual item in a `SELECT` projection with an optional alias.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelectItem {
    pub expr: Expr,
    pub alias: Option<String>,
}

/// An item in an `ORDER BY` clause.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderByItem {
    pub expr: Expr,
    pub asc: bool,
}

/// Industrial AST representing all facets of a streaming SQL query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RichSqlStatement {
    pub select: Vec<SelectItem>,
    pub from: String,
    pub from_alias: Option<String>,
    pub where_clause: Option<Expr>,
    pub window_ms: Option<u64>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<OrderByItem>,
    pub limit: Option<usize>,
}

impl ParsedQuery {
    /// Converts a legacy `ParsedQuery` into a `RichSqlStatement`.
    pub fn to_rich(&self) -> RichSqlStatement {
        let select = self
            .select
            .iter()
            .map(|s| {
                let expr = parse_expr_str(s).unwrap_or_else(|_| Expr::Column(s.clone()));
                SelectItem { expr, alias: None }
            })
            .collect();
        let group_by = self
            .group_by
            .iter()
            .map(|g| parse_expr_str(g).unwrap_or_else(|_| Expr::Column(g.clone())))
            .collect();
        RichSqlStatement {
            select,
            from: self.from.clone(),
            from_alias: None,
            where_clause: self.where_clause.clone(),
            window_ms: self.window_ms,
            group_by,
            having: None,
            order_by: Vec::new(),
            limit: self.limit,
        }
    }
}

// ============================================================================
// 3. Expression Parser (Recursive Descent with Precedence)
// ============================================================================

/// Helper parser context for tokens.
pub struct SqlParser {
    tokens: Vec<SqlToken>,
    pos: usize,
}

impl SqlParser {
    pub fn new(tokens: Vec<SqlToken>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn peek(&self) -> &SqlToken {
        self.tokens.get(self.pos).unwrap_or(&SqlToken::Eof)
    }

    fn advance(&mut self) -> SqlToken {
        if self.pos < self.tokens.len() {
            let tok = self.tokens[self.pos].clone();
            self.pos += 1;
            tok
        } else {
            SqlToken::Eof
        }
    }

    fn match_token(&mut self, expected: &SqlToken) -> bool {
        if self.peek() == expected {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: &SqlToken) -> Result<SqlToken, String> {
        let current = self.peek();
        if current == expected {
            Ok(self.advance())
        } else {
            Err(format!(
                "Expected token {:?}, found {:?}",
                expected, current
            ))
        }
    }

    // --- Expression Hierarchy ---

    pub fn parse_expr(&mut self) -> Result<Expr, String> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_and()?;
        while self.match_token(&SqlToken::Or) {
            let right = self.parse_and()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_not()?;
        while self.match_token(&SqlToken::And) {
            let right = self.parse_not()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr, String> {
        if self.match_token(&SqlToken::Not) {
            let inner = self.parse_not()?;
            Ok(Expr::Not(Box::new(inner)))
        } else {
            self.parse_comparison()
        }
    }

    fn parse_comparison(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_additive()?;

        loop {
            // Check IS [NOT] NULL
            if self.match_token(&SqlToken::Is) {
                if self.match_token(&SqlToken::Not) {
                    self.expect(&SqlToken::Null)?;
                    left = Expr::IsNotNull(Box::new(left));
                    continue;
                } else if self.match_token(&SqlToken::Null) {
                    left = Expr::IsNull(Box::new(left));
                    continue;
                } else {
                    return Err("Expected NULL or NOT NULL after IS".to_string());
                }
            }

            // Check BETWEEN low AND high (desugared to Gte && Lte)
            if self.match_token(&SqlToken::Between) {
                let low = self.parse_additive()?;
                self.expect(&SqlToken::And)?;
                let high = self.parse_additive()?;
                let gte = Expr::Gte(Box::new(left.clone()), Box::new(low));
                let lte = Expr::Lte(Box::new(left), Box::new(high));
                left = Expr::And(Box::new(gte), Box::new(lte));
                continue;
            }

            // Check IN (v1, v2, ...) desugared to chain of ORs
            if self.match_token(&SqlToken::In) {
                self.expect(&SqlToken::LParen)?;
                let mut values = Vec::new();
                if self.peek() != &SqlToken::RParen {
                    values.push(self.parse_expr()?);
                    while self.match_token(&SqlToken::Comma) {
                        values.push(self.parse_expr()?);
                    }
                }
                self.expect(&SqlToken::RParen)?;

                if values.is_empty() {
                    left = Expr::Literal(Datum::Bool(false));
                } else {
                    let mut or_chain =
                        Expr::Eq(Box::new(left.clone()), Box::new(values[0].clone()));
                    for val in values.into_iter().skip(1) {
                        let eq = Expr::Eq(Box::new(left.clone()), Box::new(val));
                        or_chain = Expr::Or(Box::new(or_chain), Box::new(eq));
                    }
                    left = or_chain;
                }
                continue;
            }

            // Standard binary comparisons
            match self.peek() {
                SqlToken::Eq => {
                    self.advance();
                    let right = self.parse_additive()?;
                    left = Expr::Eq(Box::new(left), Box::new(right));
                }
                SqlToken::Neq => {
                    self.advance();
                    let right = self.parse_additive()?;
                    left = Expr::Neq(Box::new(left), Box::new(right));
                }
                SqlToken::Lt => {
                    self.advance();
                    let right = self.parse_additive()?;
                    left = Expr::Lt(Box::new(left), Box::new(right));
                }
                SqlToken::Lte => {
                    self.advance();
                    let right = self.parse_additive()?;
                    left = Expr::Lte(Box::new(left), Box::new(right));
                }
                SqlToken::Gt => {
                    self.advance();
                    let right = self.parse_additive()?;
                    left = Expr::Gt(Box::new(left), Box::new(right));
                }
                SqlToken::Gte => {
                    self.advance();
                    let right = self.parse_additive()?;
                    left = Expr::Gte(Box::new(left), Box::new(right));
                }
                _ => break,
            }
        }

        Ok(left)
    }

    fn parse_additive(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_multiplicative()?;
        while let SqlToken::Plus | SqlToken::Minus = self.peek() {
            let op = self.advance();
            let right = self.parse_multiplicative()?;
            match op {
                SqlToken::Plus => left = Expr::Add(Box::new(left), Box::new(right)),
                SqlToken::Minus => left = Expr::Sub(Box::new(left), Box::new(right)),
                _ => unreachable!(),
            }
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_unary()?;
        while let SqlToken::Star | SqlToken::Slash = self.peek() {
            let op = self.advance();
            let right = self.parse_unary()?;
            match op {
                SqlToken::Star => left = Expr::Mul(Box::new(left), Box::new(right)),
                SqlToken::Slash => left = Expr::Div(Box::new(left), Box::new(right)),
                _ => unreachable!(),
            }
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, String> {
        if self.match_token(&SqlToken::Minus) {
            let operand = self.parse_primary()?;
            Ok(Expr::Sub(
                Box::new(Expr::Literal(Datum::Int64(0))),
                Box::new(operand),
            ))
        } else {
            // Unary plus is a no-op: consume it (if present) and parse the operand.
            self.match_token(&SqlToken::Plus);
            self.parse_primary()
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, String> {
        match self.peek().clone() {
            SqlToken::Number(num) => {
                self.advance();
                if num.fract() == 0.0 && num >= i64::MIN as f64 && num <= i64::MAX as f64 {
                    Ok(Expr::Literal(Datum::Int64(num as i64)))
                } else {
                    Ok(Expr::Literal(Datum::Float64(num)))
                }
            }
            SqlToken::StringLiteral(s) => {
                self.advance();
                Ok(Expr::Literal(Datum::Utf8(s)))
            }
            SqlToken::Boolean(b) => {
                self.advance();
                Ok(Expr::Literal(Datum::Bool(b)))
            }
            SqlToken::Null => {
                self.advance();
                Ok(Expr::Literal(Datum::Null))
            }
            SqlToken::LParen => {
                self.advance();
                let inner = self.parse_expr()?;
                self.expect(&SqlToken::RParen)?;
                Ok(inner)
            }
            SqlToken::Case => {
                self.advance();
                let mut branches = Vec::new();
                while self.match_token(&SqlToken::When) {
                    let cond = self.parse_expr()?;
                    self.expect(&SqlToken::Then)?;
                    let then_expr = self.parse_expr()?;
                    branches.push((cond, then_expr));
                }
                if branches.is_empty() {
                    return Err("CASE statement requires at least one WHEN branch".to_string());
                }
                let else_expr = if self.match_token(&SqlToken::Else) {
                    Some(Box::new(self.parse_expr()?))
                } else {
                    None
                };
                self.expect(&SqlToken::End)?;
                Ok(Expr::CaseWhen {
                    branches,
                    else_expr,
                })
            }
            SqlToken::Coalesce => {
                self.advance();
                self.expect(&SqlToken::LParen)?;
                let mut args = Vec::new();
                if self.peek() != &SqlToken::RParen {
                    args.push(self.parse_expr()?);
                    while self.match_token(&SqlToken::Comma) {
                        args.push(self.parse_expr()?);
                    }
                }
                self.expect(&SqlToken::RParen)?;
                if args.is_empty() {
                    return Err("COALESCE requires at least 1 argument".to_string());
                }
                Ok(Expr::Coalesce(args))
            }
            SqlToken::Upper => {
                self.advance();
                self.expect(&SqlToken::LParen)?;
                let inner = self.parse_expr()?;
                self.expect(&SqlToken::RParen)?;
                Ok(Expr::Upper(Box::new(inner)))
            }
            SqlToken::Lower => {
                self.advance();
                self.expect(&SqlToken::LParen)?;
                let inner = self.parse_expr()?;
                self.expect(&SqlToken::RParen)?;
                Ok(Expr::Lower(Box::new(inner)))
            }
            SqlToken::Abs => {
                self.advance();
                self.expect(&SqlToken::LParen)?;
                let inner = self.parse_expr()?;
                self.expect(&SqlToken::RParen)?;
                Ok(Expr::Abs(Box::new(inner)))
            }
            SqlToken::Identifier(name) => {
                self.advance();
                // Check if identifier is actually a scalar function
                if self.peek() == &SqlToken::LParen {
                    let upper_name = name.to_ascii_uppercase();
                    if upper_name == "UPPER" {
                        self.advance();
                        let inner = self.parse_expr()?;
                        self.expect(&SqlToken::RParen)?;
                        return Ok(Expr::Upper(Box::new(inner)));
                    } else if upper_name == "LOWER" {
                        self.advance();
                        let inner = self.parse_expr()?;
                        self.expect(&SqlToken::RParen)?;
                        return Ok(Expr::Lower(Box::new(inner)));
                    } else if upper_name == "ABS" {
                        self.advance();
                        let inner = self.parse_expr()?;
                        self.expect(&SqlToken::RParen)?;
                        return Ok(Expr::Abs(Box::new(inner)));
                    } else if upper_name == "COALESCE" {
                        self.advance();
                        let mut args = Vec::new();
                        if self.peek() != &SqlToken::RParen {
                            args.push(self.parse_expr()?);
                            while self.match_token(&SqlToken::Comma) {
                                args.push(self.parse_expr()?);
                            }
                        }
                        self.expect(&SqlToken::RParen)?;
                        return Ok(Expr::Coalesce(args));
                    }
                }
                Ok(Expr::Column(name))
            }
            other => Err(format!("Unexpected token in expression: {:?}", other)),
        }
    }
}

/// Helper to parse a single SQL expression string into an [`Expr`].
pub fn parse_expr_str(expr_sql: &str) -> Result<Expr, String> {
    let tokens = tokenize_sql(expr_sql)?;
    let mut parser = SqlParser::new(tokens);
    let expr = parser.parse_expr()?;
    if parser.peek() != &SqlToken::Eof && parser.peek() != &SqlToken::Semicolon {
        return Err(format!("Unexpected trailing tokens: {:?}", parser.peek()));
    }
    Ok(expr)
}

// ============================================================================
// 4. Query & Streaming Clause Parser
// ============================================================================

impl SqlParser {
    /// Parses an entire SQL query into a [`RichSqlStatement`].
    pub fn parse_rich_query(&mut self) -> Result<RichSqlStatement, String> {
        self.expect(&SqlToken::Select)?;

        // 1. Projections
        let mut select_items = Vec::new();
        loop {
            if self.match_token(&SqlToken::Star) {
                select_items.push(SelectItem {
                    expr: Expr::Column("*".to_string()),
                    alias: None,
                });
            } else {
                let expr = self.parse_expr()?;
                let alias = if self.match_token(&SqlToken::As) {
                    match self.advance() {
                        SqlToken::Identifier(a) => Some(a),
                        tok => {
                            return Err(format!(
                                "Expected alias identifier after AS, found {:?}",
                                tok
                            ))
                        }
                    }
                } else if let SqlToken::Identifier(a) = self.peek() {
                    // Check that it's not a reserved keyword
                    let upper = a.to_ascii_uppercase();
                    if !["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT"]
                        .contains(&upper.as_str())
                    {
                        let a_clone = a.clone();
                        self.advance();
                        Some(a_clone)
                    } else {
                        None
                    }
                } else {
                    None
                };
                select_items.push(SelectItem { expr, alias });
            }

            if !self.match_token(&SqlToken::Comma) {
                break;
            }
        }

        // 2. FROM clause
        self.expect(&SqlToken::From)?;
        let from_table: String;
        let mut window_ms: Option<u64> = None;

        // Check for streaming TUMBLE window in FROM:
        // FROM TUMBLE(source_table, DESCRIPTOR(ts_col), INTERVAL '10' SECOND)
        if self.peek() == &SqlToken::Tumble {
            self.advance();
            self.expect(&SqlToken::LParen)?;

            // Source table
            from_table = match self.advance() {
                SqlToken::Identifier(t) => t,
                tok => {
                    return Err(format!(
                        "Expected table identifier in TUMBLE, found {:?}",
                        tok
                    ))
                }
            };
            self.expect(&SqlToken::Comma)?;

            // DESCRIPTOR(ts_col)
            self.expect(&SqlToken::Descriptor)?;
            self.expect(&SqlToken::LParen)?;
            let _ts_col = match self.advance() {
                SqlToken::Identifier(c) => c,
                tok => {
                    return Err(format!(
                        "Expected timestamp column in DESCRIPTOR, found {:?}",
                        tok
                    ))
                }
            };
            self.expect(&SqlToken::RParen)?;
            self.expect(&SqlToken::Comma)?;

            // INTERVAL '10' SECOND
            let ms = self.parse_interval_ms()?;
            window_ms = Some(ms);

            self.expect(&SqlToken::RParen)?;
        } else {
            from_table = match self.advance() {
                SqlToken::Identifier(t) => t,
                SqlToken::StringLiteral(t) => t,
                tok => return Err(format!("Expected table name in FROM, found {:?}", tok)),
            };
        }

        // Optional FROM alias
        let from_alias = if self.match_token(&SqlToken::As) {
            match self.advance() {
                SqlToken::Identifier(a) => Some(a),
                tok => return Err(format!("Expected table alias after AS, found {:?}", tok)),
            }
        } else {
            None
        };

        // 3. Optional WHERE clause
        let where_clause = if self.match_token(&SqlToken::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        // 4. Optional GROUP BY clause
        let mut group_by = Vec::new();
        if self.match_token(&SqlToken::GroupBy)
            || (self.match_token(&SqlToken::Group) && self.match_token(&SqlToken::By))
        {
            loop {
                // Check if GROUP BY has TUMBLE function:
                // GROUP BY TUMBLE(ts, 10000) or TUMBLE(DESCRIPTOR(ts), INTERVAL '10' SECOND)
                if self.peek() == &SqlToken::Tumble {
                    self.advance();
                    self.expect(&SqlToken::LParen)?;
                    let first_arg = self.parse_expr()?;
                    self.expect(&SqlToken::Comma)?;

                    let tumble_ms = if self.peek() == &SqlToken::Interval {
                        self.parse_interval_ms()?
                    } else {
                        match self.advance() {
                            SqlToken::Number(n) => n as u64,
                            tok => {
                                return Err(format!(
                                    "Expected window interval or number, found {:?}",
                                    tok
                                ))
                            }
                        }
                    };
                    self.expect(&SqlToken::RParen)?;
                    window_ms = Some(tumble_ms);
                    group_by.push(first_arg);
                } else {
                    group_by.push(self.parse_expr()?);
                }

                if !self.match_token(&SqlToken::Comma) {
                    break;
                }
            }
        }

        // 5. Optional HAVING clause
        let having = if self.match_token(&SqlToken::Having) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        // 6. Optional ORDER BY clause
        let mut order_by = Vec::new();
        if self.match_token(&SqlToken::OrderBy)
            || (self.match_token(&SqlToken::Order) && self.match_token(&SqlToken::By))
        {
            loop {
                let expr = self.parse_expr()?;
                let asc = if self.match_token(&SqlToken::Desc) {
                    false
                } else {
                    self.match_token(&SqlToken::Asc);
                    true
                };
                order_by.push(OrderByItem { expr, asc });

                if !self.match_token(&SqlToken::Comma) {
                    break;
                }
            }
        }

        // 7. Optional LIMIT clause
        let limit = if self.match_token(&SqlToken::Limit) {
            match self.advance() {
                SqlToken::Number(n) => Some(n as usize),
                tok => return Err(format!("Expected integer count in LIMIT, found {:?}", tok)),
            }
        } else {
            None
        };

        // Consume optional trailing semicolon
        self.match_token(&SqlToken::Semicolon);

        Ok(RichSqlStatement {
            select: select_items,
            from: from_table,
            from_alias,
            where_clause,
            window_ms,
            group_by,
            having,
            order_by,
            limit,
        })
    }

    /// Parses an `INTERVAL 'val' UNIT` construct and returns total milliseconds.
    fn parse_interval_ms(&mut self) -> Result<u64, String> {
        self.expect(&SqlToken::Interval)?;
        let count: f64 = match self.advance() {
            SqlToken::StringLiteral(s) => s
                .parse::<f64>()
                .map_err(|e| format!("Invalid interval number '{}': {}", s, e))?,
            SqlToken::Number(n) => n,
            tok => return Err(format!("Expected interval value, found {:?}", tok)),
        };

        let unit_tok = self.advance();
        let multiplier_ms = match unit_tok {
            SqlToken::Second | SqlToken::Seconds => 1_000.0,
            SqlToken::Minute | SqlToken::Minutes => 60_000.0,
            SqlToken::Hour | SqlToken::Hours => 3_600_000.0,
            SqlToken::Identifier(ref id) => {
                let up = id.to_ascii_uppercase();
                match up.as_str() {
                    "SECOND" | "SECONDS" => 1_000.0,
                    "MINUTE" | "MINUTES" => 60_000.0,
                    "HOUR" | "HOURS" => 3_600_000.0,
                    "MS" | "MILLISECOND" | "MILLISECONDS" => 1.0,
                    _ => return Err(format!("Unsupported interval unit '{}'", id)),
                }
            }
            tok => {
                return Err(format!(
                    "Expected interval unit (SECOND, MINUTE, HOUR), found {:?}",
                    tok
                ))
            }
        };

        Ok((count * multiplier_ms) as u64)
    }
}

/// Parses SQL into a [`RichSqlStatement`].
pub fn parse_rich_sql(sql: &str) -> Result<RichSqlStatement, String> {
    let tokens = tokenize_sql(sql)?;
    let mut parser = SqlParser::new(tokens);
    parser.parse_rich_query()
}

/// Converts an [`Expr`] back into a readable SQL column or expression representation.
pub fn expr_to_sql_representation(expr: &Expr) -> String {
    match expr {
        Expr::Column(c) => c.clone(),
        Expr::Literal(Datum::Int64(i)) => i.to_string(),
        Expr::Literal(Datum::Float64(f)) => f.to_string(),
        Expr::Literal(Datum::Utf8(t)) => format!("'{}'", t),
        Expr::Literal(Datum::Bool(b)) => {
            if *b {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        Expr::Literal(Datum::Null) => "NULL".to_string(),
        Expr::Upper(e) => format!("UPPER({})", expr_to_sql_representation(e)),
        Expr::Lower(e) => format!("LOWER({})", expr_to_sql_representation(e)),
        Expr::Abs(e) => format!("ABS({})", expr_to_sql_representation(e)),
        Expr::Add(l, r) => format!(
            "({} + {})",
            expr_to_sql_representation(l),
            expr_to_sql_representation(r)
        ),
        Expr::Sub(l, r) => format!(
            "({} - {})",
            expr_to_sql_representation(l),
            expr_to_sql_representation(r)
        ),
        Expr::Mul(l, r) => format!(
            "({} * {})",
            expr_to_sql_representation(l),
            expr_to_sql_representation(r)
        ),
        Expr::Div(l, r) => format!(
            "({} / {})",
            expr_to_sql_representation(l),
            expr_to_sql_representation(r)
        ),
        _ => "expr".to_string(),
    }
}

/// Parses streaming SQL into the backwards-compatible [`ParsedQuery`].
pub fn parse_streaming_sql(sql: &str) -> Result<ParsedQuery, String> {
    let rich = parse_rich_sql(sql)?;

    let select: Vec<String> = rich
        .select
        .iter()
        .map(|item| {
            if let Some(ref alias) = item.alias {
                alias.clone()
            } else {
                expr_to_sql_representation(&item.expr)
            }
        })
        .collect();

    let group_by: Vec<String> = rich
        .group_by
        .iter()
        .map(expr_to_sql_representation)
        .collect();

    Ok(ParsedQuery {
        select,
        from: rich.from,
        where_clause: rich.where_clause,
        window_ms: rich.window_ms,
        group_by,
        limit: rich.limit,
    })
}

// ============================================================================
// 5. Query Compiler (ParsedQuery -> LogicalPlan)
// ============================================================================

/// Compiles a [`ParsedQuery`] into an executable [`LogicalPlan`] pipeline.
pub fn compile_to_logical_plan(query: &ParsedQuery) -> Result<LogicalPlan, String> {
    // 1. Base Scan operator
    let mut plan = LogicalPlan::Scan {
        source: query.from.clone(),
        columns: query.select.clone(),
    };

    // 2. Optional Filter
    if let Some(ref predicate) = query.where_clause {
        plan = LogicalPlan::Filter {
            predicate: predicate.clone(),
            input: Box::new(plan),
        };
    }

    // 3. Optional Window Aggregation
    if let Some(window_ms) = query.window_ms {
        plan = LogicalPlan::WindowAgg {
            window_ms,
            group_by: query.group_by.clone(),
            input: Box::new(plan),
        };
    }

    // 4. Projections
    let projections: Vec<(String, Expr)> = query
        .select
        .iter()
        .map(|s| {
            let expr = parse_expr_str(s).unwrap_or_else(|_| Expr::Column(s.clone()));
            (s.clone(), expr)
        })
        .collect();

    plan = LogicalPlan::Project {
        projections,
        input: Box::new(plan),
    };

    // 5. Optional Limit
    if let Some(count) = query.limit {
        plan = LogicalPlan::Limit {
            count,
            input: Box::new(plan),
        };
    }

    Ok(plan)
}

// ============================================================================
// 6. Semantic Schema & Type Analyzer
// ============================================================================

/// Primitive SQL data types recognized by the semantic catalog.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SqlDataType {
    Boolean,
    Integer,
    Float,
    Text,
    Timestamp,
    Bytes,
    Any,
}

/// Column schema definition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: SqlDataType,
    pub nullable: bool,
}

/// Schema definition for a table or stream source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableSchema {
    pub table_name: String,
    pub columns: HashMap<String, ColumnDef>,
}

impl TableSchema {
    pub fn new(table_name: impl Into<String>) -> Self {
        Self {
            table_name: table_name.into(),
            columns: HashMap::new(),
        }
    }

    pub fn with_column(
        mut self,
        name: impl Into<String>,
        data_type: SqlDataType,
        nullable: bool,
    ) -> Self {
        let name_str = name.into();
        self.columns.insert(
            name_str.clone(),
            ColumnDef {
                name: name_str,
                data_type,
                nullable,
            },
        );
        self
    }
}

/// System catalog holding registered tables for semantic validation.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SqlCatalog {
    pub tables: HashMap<String, TableSchema>,
}

impl SqlCatalog {
    pub fn new() -> Self {
        Self {
            tables: HashMap::new(),
        }
    }

    pub fn register_table(&mut self, schema: TableSchema) {
        self.tables.insert(schema.table_name.clone(), schema);
    }
}

/// Semantic diagnostic message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SemanticDiagnostic {
    pub message: String,
    pub is_error: bool,
}

/// Industrial semantic analyzer for streaming SQL queries.
pub struct SqlSemanticAnalyzer<'a> {
    catalog: &'a SqlCatalog,
}

impl<'a> SqlSemanticAnalyzer<'a> {
    pub fn new(catalog: &'a SqlCatalog) -> Self {
        Self { catalog }
    }

    /// Recursively extracts all column names referenced inside an [`Expr`].
    pub fn extract_referenced_columns(expr: &Expr, columns: &mut HashSet<String>) {
        match expr {
            Expr::Column(c) => {
                if c != "*" {
                    columns.insert(c.clone());
                }
            }
            Expr::Literal(_) => {}
            Expr::Add(l, r)
            | Expr::Sub(l, r)
            | Expr::Mul(l, r)
            | Expr::Div(l, r)
            | Expr::Eq(l, r)
            | Expr::Neq(l, r)
            | Expr::Lt(l, r)
            | Expr::Lte(l, r)
            | Expr::Gt(l, r)
            | Expr::Gte(l, r)
            | Expr::And(l, r)
            | Expr::Or(l, r) => {
                Self::extract_referenced_columns(l, columns);
                Self::extract_referenced_columns(r, columns);
            }
            Expr::Not(e)
            | Expr::IsNull(e)
            | Expr::IsNotNull(e)
            | Expr::Upper(e)
            | Expr::Lower(e)
            | Expr::Abs(e) => {
                Self::extract_referenced_columns(e, columns);
            }
            Expr::Coalesce(args) => {
                for arg in args {
                    Self::extract_referenced_columns(arg, columns);
                }
            }
            Expr::CaseWhen {
                branches,
                else_expr,
            } => {
                for (cond, val) in branches {
                    Self::extract_referenced_columns(cond, columns);
                    Self::extract_referenced_columns(val, columns);
                }
                if let Some(el) = else_expr {
                    Self::extract_referenced_columns(el, columns);
                }
            }
        }
    }

    /// Validates a [`RichSqlStatement`] against the registered catalog.
    pub fn validate_rich_statement(
        &self,
        stmt: &RichSqlStatement,
    ) -> Result<(), Vec<SemanticDiagnostic>> {
        let mut diagnostics = Vec::new();

        // 1. Verify table exists in catalog
        let table_schema = match self.catalog.tables.get(&stmt.from) {
            Some(schema) => schema,
            None => {
                diagnostics.push(SemanticDiagnostic {
                    message: format!("Table or stream '{}' not found in catalog", stmt.from),
                    is_error: true,
                });
                return Err(diagnostics);
            }
        };

        // 2. Detect duplicate output aliases
        let mut seen_aliases = HashSet::new();
        for item in &stmt.select {
            if let Some(ref alias) = item.alias {
                if !seen_aliases.insert(alias.clone()) {
                    diagnostics.push(SemanticDiagnostic {
                        message: format!("Duplicate column alias '{}' in SELECT list", alias),
                        is_error: true,
                    });
                }
            }
        }

        // 3. Verify all referenced columns exist in schema
        let mut referenced_cols = HashSet::new();
        for item in &stmt.select {
            Self::extract_referenced_columns(&item.expr, &mut referenced_cols);
        }
        if let Some(ref where_expr) = stmt.where_clause {
            Self::extract_referenced_columns(where_expr, &mut referenced_cols);
        }
        for g in &stmt.group_by {
            Self::extract_referenced_columns(g, &mut referenced_cols);
        }
        if let Some(ref having_expr) = stmt.having {
            Self::extract_referenced_columns(having_expr, &mut referenced_cols);
        }
        for ob in &stmt.order_by {
            Self::extract_referenced_columns(&ob.expr, &mut referenced_cols);
        }

        for col in referenced_cols {
            if !table_schema.columns.contains_key(&col) {
                diagnostics.push(SemanticDiagnostic {
                    message: format!("Column '{}' does not exist in table '{}'", col, stmt.from),
                    is_error: true,
                });
            }
        }

        // 4. Validate GROUP BY rules:
        // If GROUP BY is non-empty, all non-aggregate expressions in SELECT must be in GROUP BY.
        if !stmt.group_by.is_empty() {
            let mut group_cols = HashSet::new();
            for g in &stmt.group_by {
                Self::extract_referenced_columns(g, &mut group_cols);
            }

            for item in &stmt.select {
                let mut item_cols = HashSet::new();
                Self::extract_referenced_columns(&item.expr, &mut item_cols);
                for c in item_cols {
                    if !group_cols.contains(&c) {
                        diagnostics.push(SemanticDiagnostic {
                            message: format!("Column '{}' must appear in GROUP BY clause or be used in an aggregate function", c),
                            is_error: true,
                        });
                    }
                }
            }
        }

        if diagnostics.is_empty() {
            Ok(())
        } else {
            Err(diagnostics)
        }
    }
}

/// Convenience function to validate a [`ParsedQuery`] against a [`SqlCatalog`].
pub fn validate_query_against_schema(
    query: &ParsedQuery,
    catalog: &SqlCatalog,
) -> Result<(), Vec<String>> {
    let rich = query.to_rich();
    let analyzer = SqlSemanticAnalyzer::new(catalog);
    match analyzer.validate_rich_statement(&rich) {
        Ok(()) => Ok(()),
        Err(diags) => Err(diags.into_iter().map(|d| d.message).collect()),
    }
}

// ============================================================================
// 7. Comprehensive Unit Tests (14 Tests)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_test_catalog() -> SqlCatalog {
        let mut catalog = SqlCatalog::new();
        let schema = TableSchema::new("orders")
            .with_column("id", SqlDataType::Integer, false)
            .with_column("user_id", SqlDataType::Integer, false)
            .with_column("amount", SqlDataType::Float, false)
            .with_column("status", SqlDataType::Text, false)
            .with_column("ts", SqlDataType::Timestamp, false);
        catalog.register_table(schema);
        catalog
    }

    #[test]
    fn test_01_tokenize_basic_sql() {
        let sql = "SELECT id, status FROM orders WHERE amount > 100.5;";
        let tokens = tokenize_sql(sql).expect("Tokenization should succeed");
        assert!(tokens.contains(&SqlToken::Select));
        assert!(tokens.contains(&SqlToken::From));
        assert!(tokens.contains(&SqlToken::Where));
        assert!(tokens.contains(&SqlToken::Gt));
        assert!(tokens.contains(&SqlToken::Number(100.5)));
    }

    #[test]
    fn test_02_parse_case_when() {
        let sql = "SELECT CASE WHEN amount >= 1000 THEN 'whale' WHEN amount >= 100 THEN 'regular' ELSE 'micro' END AS tier FROM orders;";
        let rich = parse_rich_sql(sql).expect("CASE WHEN query should parse");
        assert_eq!(rich.select.len(), 1);
        assert_eq!(rich.select[0].alias.as_deref(), Some("tier"));

        match &rich.select[0].expr {
            Expr::CaseWhen {
                branches,
                else_expr,
            } => {
                assert_eq!(branches.len(), 2);
                assert!(else_expr.is_some());
            }
            other => panic!("Expected Expr::CaseWhen, got {:?}", other),
        }
    }

    #[test]
    fn test_03_parse_coalesce() {
        let sql = "SELECT COALESCE(status, 'UNKNOWN') AS safe_status FROM orders;";
        let rich = parse_rich_sql(sql).expect("COALESCE should parse");
        match &rich.select[0].expr {
            Expr::Coalesce(args) => {
                assert_eq!(args.len(), 2);
                assert_eq!(args[0], Expr::Column("status".to_string()));
            }
            other => panic!("Expected Expr::Coalesce, got {:?}", other),
        }
    }

    #[test]
    fn test_04_parse_is_null_and_is_not_null() {
        let sql1 = "SELECT id FROM orders WHERE status IS NULL;";
        let q1 = parse_streaming_sql(sql1).unwrap();
        assert_eq!(
            q1.where_clause,
            Some(Expr::IsNull(Box::new(Expr::Column("status".to_string()))))
        );

        let sql2 = "SELECT id FROM orders WHERE status IS NOT NULL;";
        let q2 = parse_streaming_sql(sql2).unwrap();
        assert_eq!(
            q2.where_clause,
            Some(Expr::IsNotNull(Box::new(Expr::Column(
                "status".to_string()
            ))))
        );
    }

    #[test]
    fn test_05_parse_between_desugaring() {
        let sql = "SELECT id FROM orders WHERE amount BETWEEN 50 AND 150;";
        let q = parse_streaming_sql(sql).unwrap();
        match q.where_clause.unwrap() {
            Expr::And(left, right) => {
                assert_eq!(
                    *left,
                    Expr::Gte(
                        Box::new(Expr::Column("amount".to_string())),
                        Box::new(Expr::Literal(Datum::Int64(50)))
                    )
                );
                assert_eq!(
                    *right,
                    Expr::Lte(
                        Box::new(Expr::Column("amount".to_string())),
                        Box::new(Expr::Literal(Datum::Int64(150)))
                    )
                );
            }
            other => panic!("Expected Expr::And for BETWEEN, got {:?}", other),
        }
    }

    #[test]
    fn test_06_parse_in_list_desugaring() {
        let sql = "SELECT id FROM orders WHERE status IN ('PAID', 'SHIPPED');";
        let q = parse_streaming_sql(sql).unwrap();
        match q.where_clause.unwrap() {
            Expr::Or(left, right) => {
                assert_eq!(
                    *left,
                    Expr::Eq(
                        Box::new(Expr::Column("status".to_string())),
                        Box::new(Expr::Literal(Datum::Utf8("PAID".to_string())))
                    )
                );
                assert_eq!(
                    *right,
                    Expr::Eq(
                        Box::new(Expr::Column("status".to_string())),
                        Box::new(Expr::Literal(Datum::Utf8("SHIPPED".to_string())))
                    )
                );
            }
            other => panic!("Expected Expr::Or for IN list, got {:?}", other),
        }
    }

    #[test]
    fn test_07_parse_scalar_functions_upper_lower_abs() {
        let sql = "SELECT UPPER(status), LOWER(status), ABS(amount) FROM orders;";
        let rich = parse_rich_sql(sql).unwrap();
        assert_eq!(rich.select.len(), 3);
        assert!(matches!(rich.select[0].expr, Expr::Upper(_)));
        assert!(matches!(rich.select[1].expr, Expr::Lower(_)));
        assert!(matches!(rich.select[2].expr, Expr::Abs(_)));
    }

    #[test]
    fn test_08_streaming_tumble_window_syntax1() {
        let sql =
            "SELECT user_id, amount FROM TUMBLE(orders, DESCRIPTOR(ts), INTERVAL '10' SECOND);";
        let q = parse_streaming_sql(sql).expect("TUMBLE in FROM should parse");
        assert_eq!(q.from, "orders");
        assert_eq!(q.window_ms, Some(10_000));
    }

    #[test]
    fn test_09_streaming_tumble_window_syntax2() {
        let sql = "SELECT user_id, amount FROM orders GROUP BY user_id, TUMBLE(ts, 5000);";
        let q = parse_streaming_sql(sql).expect("TUMBLE in GROUP BY should parse");
        assert_eq!(q.from, "orders");
        assert_eq!(q.window_ms, Some(5000));
        assert!(q.group_by.contains(&"user_id".to_string()));
    }

    #[test]
    fn test_10_rich_sql_having_and_order_by() {
        let sql = "SELECT user_id FROM orders GROUP BY user_id HAVING amount > 500 ORDER BY user_id DESC LIMIT 10;";
        let rich = parse_rich_sql(sql).unwrap();
        assert!(rich.having.is_some());
        assert_eq!(rich.order_by.len(), 1);
        assert!(!rich.order_by[0].asc);
        assert_eq!(rich.limit, Some(10));
    }

    #[test]
    fn test_11_compile_to_logical_plan() {
        let sql = "SELECT user_id FROM orders WHERE amount > 50 GROUP BY user_id, TUMBLE(ts, 10000) LIMIT 5;";
        let query = parse_streaming_sql(sql).unwrap();
        let plan =
            compile_to_logical_plan(&query).expect("Compilation to LogicalPlan must succeed");

        match plan {
            LogicalPlan::Limit { count, input } => {
                assert_eq!(count, 5);
                match *input {
                    LogicalPlan::Project { input, .. } => match *input {
                        LogicalPlan::WindowAgg {
                            window_ms, input, ..
                        } => {
                            assert_eq!(window_ms, 10000);
                            match *input {
                                LogicalPlan::Filter { input, .. } => match *input {
                                    LogicalPlan::Scan { source, .. } => {
                                        assert_eq!(source, "orders");
                                    }
                                    other => panic!("Expected Scan, got {:?}", other),
                                },
                                other => panic!("Expected Filter, got {:?}", other),
                            }
                        }
                        other => panic!("Expected WindowAgg, got {:?}", other),
                    },
                    other => panic!("Expected Project, got {:?}", other),
                }
            }
            other => panic!("Expected Limit, got {:?}", other),
        }
    }

    #[test]
    fn test_12_semantic_analyzer_valid_query() {
        let catalog = setup_test_catalog();
        let query =
            parse_streaming_sql("SELECT user_id, status FROM orders WHERE amount > 10;").unwrap();
        assert!(validate_query_against_schema(&query, &catalog).is_ok());
    }

    #[test]
    fn test_13_semantic_analyzer_missing_column() {
        let catalog = setup_test_catalog();
        let query = parse_streaming_sql("SELECT nonexistent_col FROM orders;").unwrap();
        let res = validate_query_against_schema(&query, &catalog);
        assert!(res.is_err());
        let errs = res.unwrap_err();
        assert!(errs[0].contains("nonexistent_col"));
    }

    #[test]
    fn test_14_semantic_analyzer_duplicate_alias_and_agg_validation() {
        let catalog = setup_test_catalog();
        // Missing GROUP BY for status
        let query_invalid_agg =
            parse_streaming_sql("SELECT user_id, status FROM orders GROUP BY user_id;").unwrap();
        let res = validate_query_against_schema(&query_invalid_agg, &catalog);
        assert!(res.is_err());
        let errs = res.unwrap_err();
        assert!(errs.iter().any(|e| e.contains("GROUP BY")));

        // Duplicate alias
        let rich = parse_rich_sql("SELECT id AS x, user_id AS x FROM orders;").unwrap();
        let analyzer = SqlSemanticAnalyzer::new(&catalog);
        let res_alias = analyzer.validate_rich_statement(&rich);
        assert!(res_alias.is_err());
    }
}
