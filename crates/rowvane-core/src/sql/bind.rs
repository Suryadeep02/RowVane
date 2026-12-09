use super::{
    validate::{self, unsupported},
    *,
};
use crate::{Column, DataType, Value};
use sqlparser::{
    ast::{self as a},
    dialect::GenericDialect,
    parser::{Parser, ParserOptions},
    tokenizer::{Span, Token, Tokenizer},
};
use std::collections::BTreeSet;

fn byte_offset(sql: &str, line: u64, column: u64) -> usize {
    let mut start = 0;
    for (index, text) in sql.split_inclusive('\n').enumerate() {
        if index as u64 + 1 == line {
            return start
                + text
                    .char_indices()
                    .nth(column.saturating_sub(1) as usize)
                    .map_or(text.len(), |(i, _)| i);
        }
        start += text.len();
    }
    sql.len()
}
fn attach(sql: &str, span: sqlparser::tokenizer::Span, err: Error) -> Error {
    if err.details.is_some() || span.start.line == 0 || span.end.line == 0 {
        return err;
    }
    err.at(
        byte_offset(sql, span.start.line, span.start.column),
        byte_offset(sql, span.end.line, span.end.column),
    )
}

fn ident(i: &a::Ident) -> Result<Identifier> {
    if i.quote_style.is_some_and(|c| c != '"') {
        return Err(unsupported());
    }
    Identifier::new(&i.value, i.quote_style.is_some())
}
fn object(name: &a::ObjectName) -> Result<Identifier> {
    let [a::ObjectNamePart::Identifier(i)] = name.0.as_slice() else {
        return Err(unsupported());
    };
    ident(i)
}
fn source(factor: &a::TableFactor, catalog: &Catalog, offset: usize) -> Result<Input> {
    let a::TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_hints,
    } = factor
    else {
        return Err(unsupported());
    };
    if args.is_some()
        || !with_hints.is_empty()
        || version.is_some()
        || *with_ordinality
        || !partitions.is_empty()
        || json_path.is_some()
        || sample.is_some()
        || !index_hints.is_empty()
    {
        return Err(unsupported());
    }
    let name = object(name)?;
    let table = catalog
        .tables
        .get(&name)
        .ok_or_else(|| Error::new("UNKNOWN_TABLE", "table not found in this catalog"))?;
    let qualifier = if let Some(a::TableAlias {
        explicit: _,
        name,
        columns,
        at,
    }) = alias
    {
        if !columns.is_empty() || at.is_some() {
            return Err(unsupported());
        }
        ident(name)?
    } else {
        name.clone()
    };
    Ok(Input {
        id: table.id.clone(),
        name,
        qualifier,
        schema: table.schema.clone(),
        offset,
    })
}

struct Binder<'a> {
    inputs: Vec<Input>,
    null_extend_right: bool,
    nodes: usize,
    sql: &'a str,
}
impl Binder<'_> {
    fn at(&self, expr: &a::Expr, err: Error) -> Error {
        if err.details.is_some() {
            return err;
        }
        // Never recursively traverse a rejected AST for diagnostics. Even a
        // parser-valid tree can exceed our depth budget and the thread stack.
        let span = match expr {
            a::Expr::Identifier(i) => i.span,
            a::Expr::CompoundIdentifier(parts) => {
                parts.iter().fold(Span::empty(), |s, i| s.union(&i.span))
            }
            a::Expr::Value(v) => v.span,
            a::Expr::Function(f) => match f.name.0.as_slice() {
                [a::ObjectNamePart::Identifier(i)] => i.span,
                _ => return err,
            },
            _ => return err,
        };
        attach(self.sql, span, err)
    }
    fn tick(&mut self, depth: usize) -> Result<()> {
        self.nodes += 1;
        if depth > 32 || self.nodes > 2_000 {
            return Err(Error::new(
                "LIMIT_EXCEEDED",
                "SQL AST depth or node budget exceeded",
            ));
        }
        Ok(())
    }
    fn column(&self, expr: &a::Expr) -> Result<(usize, Column)> {
        self.resolve_column(expr).map_err(|err| self.at(expr, err))
    }
    fn resolve_column(&self, expr: &a::Expr) -> Result<(usize, Column)> {
        let (qualifier, name) = match expr {
            a::Expr::Identifier(name) => (None, ident(name)?),
            a::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                (Some(ident(&parts[0])?), ident(&parts[1])?)
            }
            _ => return Err(unsupported()),
        };
        let mut matches = Vec::new();
        for (side, input) in self.inputs.iter().enumerate() {
            if qualifier.as_ref().is_some_and(|q| q != &input.qualifier) {
                continue;
            }
            for (i, col) in input.schema.columns().iter().enumerate() {
                if col.name == name {
                    let mut bound = col.clone();
                    bound.nullable |= side == 1 && self.null_extend_right;
                    matches.push((input.offset + i, bound));
                }
            }
        }
        match matches.len() {
            0 => Err(Error::new(
                "UNKNOWN_COLUMN",
                "column or qualifier not found",
            )),
            1 => Ok(matches.remove(0)),
            _ => Err(Error::new(
                "AMBIGUOUS_COLUMN",
                "qualify the ambiguous column",
            )),
        }
    }
    fn infer(&self, expr: &a::Expr) -> Result<Option<DataType>> {
        self.infer_scalar(expr, 0).map_err(|err| self.at(expr, err))
    }
    fn infer_scalar(&self, expr: &a::Expr, depth: usize) -> Result<Option<DataType>> {
        if depth > 32 {
            return Err(unsupported());
        }
        match expr {
            a::Expr::Identifier(_) | a::Expr::CompoundIdentifier(_) => {
                Ok(Some(self.column(expr)?.1.data_type))
            }
            a::Expr::Value(v) => match &v.value {
                a::Value::Null => Ok(None),
                a::Value::Boolean(_) => Ok(Some(DataType::Bool)),
                a::Value::SingleQuotedString(_) => Ok(Some(DataType::Text)),
                a::Value::Number(n, false) if n.bytes().all(|b| b.is_ascii_digit()) => {
                    Ok(Some(DataType::Int64))
                }
                _ => Err(unsupported()),
            },
            a::Expr::UnaryOp {
                op: a::UnaryOperator::Minus,
                expr,
            } if matches!(expr.as_ref(),a::Expr::Value(v) if matches!(&v.value,a::Value::Number(n,false) if n.bytes().all(|b|b.is_ascii_digit()))) => {
                Ok(Some(DataType::Int64))
            }
            a::Expr::Nested(expr) => self.infer_scalar(expr, depth + 1),
            a::Expr::BinaryOp { left, op, right } if decimal_operator(op).is_some() => {
                let left = self.infer_scalar(left, depth + 1)?;
                let right = self.infer_scalar(right, depth + 1)?;
                let kind = left.or(right);
                if !matches!(kind, Some(DataType::Decimal(_))) {
                    return Err(unsupported());
                }
                if left.zip(right).is_some_and(|(l, r)| l != r) {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "decimal operands must have the same precision and scale",
                    ));
                }
                Ok(kind)
            }
            _ => Err(unsupported()),
        }
    }
    fn scalar(&mut self, expr: &a::Expr, hint: Option<DataType>, depth: usize) -> Result<Expr> {
        self.bind_scalar(expr, hint, depth)
            .map_err(|err| self.at(expr, err))
    }
    fn bind_scalar(
        &mut self,
        expr: &a::Expr,
        hint: Option<DataType>,
        depth: usize,
    ) -> Result<Expr> {
        self.tick(depth)?;
        let (kind, ty, nullable) = match expr {
            a::Expr::Identifier(_) | a::Expr::CompoundIdentifier(_) => {
                let (i, c) = self.column(expr)?;
                (ExprKind::Column(i), c.data_type, c.nullable)
            }
            a::Expr::Nested(inner) => return self.scalar(inner, hint, depth + 1),
            a::Expr::BinaryOp { left, op, right } if decimal_operator(op).is_some() => {
                let ty = self.infer(expr)?.ok_or_else(unsupported)?;
                let left = self.scalar(left, Some(ty), depth + 1)?;
                let right = self.scalar(right, Some(ty), depth + 1)?;
                let nullable = left.nullable || right.nullable;
                (
                    ExprKind::Binary {
                        op: decimal_operator(op).expect("checked decimal operator"),
                        left: Box::new(left),
                        right: Box::new(right),
                    },
                    ty,
                    nullable,
                )
            }
            _ => {
                self.infer(expr)?;
                let value = match expr {
                    a::Expr::Value(v) => match &v.value {
                        a::Value::Number(n, false) => Value::parse_int64(n)?,
                        a::Value::SingleQuotedString(s) => Value::Text(Some(s.clone())),
                        a::Value::Boolean(v) => Value::Bool(Some(*v)),
                        a::Value::Null => Value::typed_null(hint.unwrap_or(DataType::Int64)),
                        _ => return Err(unsupported()),
                    },
                    a::Expr::UnaryOp {
                        op: a::UnaryOperator::Minus,
                        expr,
                    } => {
                        let a::Expr::Value(v) = expr.as_ref() else {
                            return Err(unsupported());
                        };
                        let a::Value::Number(n, false) = &v.value else {
                            return Err(unsupported());
                        };
                        Value::parse_int64(&format!("-{n}"))?
                    }
                    _ => return Err(unsupported()),
                };
                value.validate()?;
                let ty = value.data_type();
                let nullable = value.is_null();
                (ExprKind::Literal(value), ty, nullable)
            }
        };
        if hint.is_some_and(|h| h != ty) {
            return Err(Error::new(
                "TYPE_MISMATCH",
                "comparison operands must have the same type",
            ));
        }
        Ok(Expr {
            kind,
            data_type: ty,
            nullable,
        })
    }
    fn predicate(&mut self, expr: &a::Expr, depth: usize) -> Result<Expr> {
        self.bind_predicate(expr, depth)
            .map_err(|err| self.at(expr, err))
    }
    fn bind_predicate(&mut self, expr: &a::Expr, depth: usize) -> Result<Expr> {
        self.tick(depth)?;
        let (kind, nullable) = match expr {
            a::Expr::Nested(e) => return self.predicate(e, depth + 1),
            a::Expr::UnaryOp {
                op: a::UnaryOperator::Not,
                expr,
            } => {
                let e = self.predicate(expr, depth + 1)?;
                let nullable = e.nullable;
                (ExprKind::Not(Box::new(e)), nullable)
            }
            a::Expr::IsNull(e) | a::Expr::IsNotNull(e) => {
                let inner = self.scalar(e, None, depth + 1)?;
                (
                    ExprKind::IsNull {
                        expr: Box::new(inner),
                        negated: matches!(expr, a::Expr::IsNotNull(_)),
                    },
                    false,
                )
            }
            a::Expr::BinaryOp { left, op, right } => {
                let op = match op {
                    a::BinaryOperator::Eq => BinaryOp::Eq,
                    a::BinaryOperator::NotEq => BinaryOp::Ne,
                    a::BinaryOperator::Lt => BinaryOp::Lt,
                    a::BinaryOperator::LtEq => BinaryOp::Le,
                    a::BinaryOperator::Gt => BinaryOp::Gt,
                    a::BinaryOperator::GtEq => BinaryOp::Ge,
                    a::BinaryOperator::And => BinaryOp::And,
                    a::BinaryOperator::Or => BinaryOp::Or,
                    _ => return Err(unsupported()),
                };
                let (left, right) = if matches!(op, BinaryOp::And | BinaryOp::Or) {
                    (
                        self.predicate(left, depth + 1)?,
                        self.predicate(right, depth + 1)?,
                    )
                } else {
                    if !column_operand(left)
                        && !column_operand(right)
                        && !arithmetic_operand(left)
                        && !arithmetic_operand(right)
                    {
                        return Err(unsupported());
                    }
                    let lt = self.infer(left)?;
                    let rt = self.infer(right)?;
                    let ty = lt.or(rt).unwrap_or(DataType::Int64);
                    if lt.zip(rt).is_some_and(|(l, r)| l != r) {
                        return Err(Error::new(
                            "TYPE_MISMATCH",
                            "comparison operand types differ",
                        ));
                    }
                    if ty == DataType::Bool && !matches!(op, BinaryOp::Eq | BinaryOp::Ne) {
                        return Err(Error::new(
                            "TYPE_MISMATCH",
                            "BOOLEAN ordering is unsupported",
                        ));
                    }
                    (
                        self.scalar(left, Some(ty), depth + 1)?,
                        self.scalar(right, Some(ty), depth + 1)?,
                    )
                };
                let nullable = left.nullable || right.nullable;
                (
                    ExprKind::Binary {
                        op,
                        left: Box::new(left),
                        right: Box::new(right),
                    },
                    nullable,
                )
            }
            _ => return Err(unsupported()),
        };
        Ok(Expr {
            kind,
            data_type: DataType::Bool,
            nullable,
        })
    }
    fn aggregate(&mut self, function: &a::Function) -> Result<(Output, DataType, bool)> {
        let name = object(&function.name)?;
        let a::FunctionArgumentList {
            duplicate_treatment,
            args,
            ..
        } = function_arguments(function)?;
        let kind = match (name.as_str(), duplicate_treatment) {
            ("sum", None) => AggregateKind::Sum,
            ("avg", None) => AggregateKind::Avg,
            ("count", None) => AggregateKind::Count,
            ("count", Some(a::DuplicateTreatment::Distinct)) => AggregateKind::CountDistinct,
            ("min", None) => AggregateKind::Min,
            ("max", None) => AggregateKind::Max,
            _ => return Err(unsupported()),
        };
        let [a::FunctionArg::Unnamed(arg)] = args.as_slice() else {
            return Err(unsupported());
        };
        let (column, input_type) = match arg {
            a::FunctionArgExpr::Wildcard if kind == AggregateKind::Count => (None, DataType::Int64),
            a::FunctionArgExpr::Expr(expr) => {
                self.tick(1)?;
                let (index, col) = self.column(expr)?;
                if matches!(kind, AggregateKind::Sum | AggregateKind::Avg)
                    && !matches!(col.data_type, DataType::Int64 | DataType::Decimal(_))
                {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "SUM and AVG require INT64 or DECIMAL",
                    ));
                }
                (Some(index), col.data_type)
            }
            _ => return Err(unsupported()),
        };
        let (data_type, nullable) = match kind {
            AggregateKind::Count | AggregateKind::CountDistinct => (DataType::Int128, false),
            AggregateKind::Sum | AggregateKind::Avg => {
                use crate::types::DecimalType;
                let scale = match input_type {
                    DataType::Decimal(kind) => kind.scale(),
                    _ => 0,
                };
                let data_type = match kind {
                    AggregateKind::Sum if input_type == DataType::Int64 => DataType::Int128,
                    AggregateKind::Sum => DataType::Decimal(DecimalType::new(38, scale)?),
                    AggregateKind::Avg => DataType::Decimal(DecimalType::new(38, scale.max(6))?),
                    _ => unreachable!(),
                };
                (data_type, true)
            }
            AggregateKind::Min | AggregateKind::Max => (input_type, true),
        };
        Ok((Output::Aggregate { kind, column }, data_type, nullable))
    }

    fn tumble(&mut self, expr: &a::Expr) -> Result<Option<WindowPlan>> {
        let a::Expr::Function(function) = expr else {
            return Ok(None);
        };
        if !object(&function.name).is_ok_and(|name| name.as_str() == "tumble_start") {
            return Ok(None);
        }
        let [input] = self.inputs.as_slice() else {
            return Err(unsupported());
        };
        let group_column = input.schema.columns().len();
        let a::FunctionArgumentList {
            duplicate_treatment: None,
            args,
            ..
        } = function_arguments(function)?
        else {
            return Err(unsupported());
        };
        let [
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(timestamp)),
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(width)),
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(origin)),
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(lateness)),
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(retention)),
        ] = args.as_slice()
        else {
            return Err(unsupported());
        };
        let (input_column, column) = self.column(timestamp)?;
        if column.data_type != DataType::TimestampUtc || column.nullable {
            return Err(Error::new(
                "INVALID_WINDOW",
                "tumbling windows require a non-null UTC timestamp column",
            ));
        }
        let ExprKind::Literal(Value::Int64(Some(origin))) =
            self.scalar(origin, Some(DataType::Int64), 1)?.kind
        else {
            return Err(unsupported());
        };
        let geometry = crate::window::TumblingWindow::new(
            duration(width)?,
            origin,
            duration(lateness)?,
            duration(retention)?,
        )?;
        Ok(Some(WindowPlan {
            input_column,
            group_column,
            geometry,
        }))
    }

    fn rolling_predicate(
        &mut self,
        expr: &a::Expr,
        rolling: &mut Option<RollingPlan>,
        depth: usize,
    ) -> Result<Option<Expr>> {
        match expr {
            a::Expr::Nested(inner) => {
                self.tick(depth)?;
                self.rolling_predicate(inner, rolling, depth + 1)
            }
            a::Expr::BinaryOp {
                left,
                op: a::BinaryOperator::And,
                right,
            } => {
                self.tick(depth)?;
                let left = self.rolling_predicate(left, rolling, depth + 1)?;
                let right = self.rolling_predicate(right, rolling, depth + 1)?;
                Ok(match (left, right) {
                    (Some(left), Some(right)) => Some(Expr {
                        data_type: DataType::Bool,
                        nullable: left.nullable || right.nullable,
                        kind: ExprKind::Binary {
                            op: BinaryOp::And,
                            left: Box::new(left),
                            right: Box::new(right),
                        },
                    }),
                    (left, right) => left.or(right),
                })
            }
            a::Expr::Function(function)
                if object(&function.name).is_ok_and(|name| name.as_str() == "rolling_last") =>
            {
                self.tick(depth)?;
                if rolling.is_some() || self.inputs.len() != 1 {
                    return Err(self.at(expr, unsupported()));
                }
                *rolling = Some(
                    self.rolling(function)
                        .map_err(|error| self.at(expr, error))?,
                );
                Ok(None)
            }
            _ => self.predicate(expr, depth).map(Some),
        }
    }

    fn rolling(&self, function: &a::Function) -> Result<RollingPlan> {
        let a::FunctionArgumentList {
            duplicate_treatment: None,
            args,
            ..
        } = function_arguments(function)?
        else {
            return Err(unsupported());
        };
        let [
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(timestamp)),
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(horizon)),
            a::FunctionArg::Unnamed(a::FunctionArgExpr::Expr(future)),
        ] = args.as_slice()
        else {
            return Err(unsupported());
        };
        let (input_column, column) = self.column(timestamp)?;
        if column.data_type != DataType::TimestampUtc || column.nullable {
            return Err(Error::new(
                "INVALID_WINDOW",
                "rolling windows require a non-null UTC timestamp column",
            ));
        }
        let geometry = crate::window::RollingWindow::new(duration(horizon)?, duration(future)?)?;
        Ok(RollingPlan {
            input_column,
            geometry,
        })
    }
}

fn function_arguments(function: &a::Function) -> Result<&a::FunctionArgumentList> {
    let a::Function {
        name: _,
        uses_odbc_syntax,
        parameters,
        args,
        within_group,
        filter,
        null_treatment,
        over,
    } = function;
    if *uses_odbc_syntax
        || !matches!(parameters, a::FunctionArguments::None)
        || !within_group.is_empty()
        || filter.is_some()
        || null_treatment.is_some()
        || over.is_some()
    {
        return Err(unsupported());
    }
    let a::FunctionArguments::List(args) = args else {
        return Err(unsupported());
    };
    if !args.clauses.is_empty() {
        return Err(unsupported());
    }
    Ok(args)
}

fn duration(expr: &a::Expr) -> Result<u64> {
    if let a::Expr::Value(value) = expr
        && let a::Value::Number(text, false) = &value.value
    {
        return crate::types::parse_integer(text);
    }
    Err(unsupported())
}

pub fn bind(sql: &str, catalog: &Catalog) -> Result<Plan> {
    if sql.len() > super::MAX_SQL_BYTES {
        return Err(Error::new("LIMIT_EXCEEDED", "SQL exceeds 32 KiB"));
    }
    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| Error::new("SQL_PARSE", e.to_string()))?;
    let mut after_comma = false;
    for t in &tokens {
        if matches!(t.token, Token::Whitespace(_)) {
            continue;
        }
        if matches!(t.token, Token::DoubleEq)
            || (after_comma
                && matches!(&t.token,Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("FROM")))
        {
            return Err(unsupported());
        }
        after_comma = matches!(t.token, Token::Comma);
    }
    let mut statements = Parser::new(&GenericDialect {})
        .with_recursion_limit(32)
        .with_options(ParserOptions::new().with_trailing_commas(false))
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|e| Error::new("SQL_PARSE", e.to_string()))?;
    if statements.len() != 1 {
        return Err(unsupported());
    }
    let a::Statement::Query(query) = statements.remove(0) else {
        return Err(unsupported());
    };
    bind_query(sql, catalog, &query).map_err(|err| {
        if err.details.is_some() {
            err
        } else {
            err.at(0, sql.len())
        }
    })
}

fn column_operand(mut expr: &a::Expr) -> bool {
    for _ in 0..=32 {
        match expr {
            a::Expr::Nested(e) => expr = e,
            a::Expr::Identifier(_) | a::Expr::CompoundIdentifier(_) => return true,
            _ => return false,
        }
    }
    false
}

fn decimal_operator(op: &a::BinaryOperator) -> Option<BinaryOp> {
    match op {
        a::BinaryOperator::Plus => Some(BinaryOp::Add),
        a::BinaryOperator::Minus => Some(BinaryOp::Subtract),
        _ => None,
    }
}

fn arithmetic_operand(mut expr: &a::Expr) -> bool {
    for _ in 0..=32 {
        match expr {
            a::Expr::Nested(inner) => expr = inner,
            a::Expr::BinaryOp { op, .. } => return decimal_operator(op).is_some(),
            _ => return false,
        }
    }
    false
}

fn bind_query(sql: &str, catalog: &Catalog, query: &a::Query) -> Result<Plan> {
    let select = validate::select(query)?;
    if select.projection.is_empty() {
        return Err(unsupported());
    }
    let [table] = select.from.as_slice() else {
        return Err(unsupported());
    };
    if table.joins.len() > 1 {
        return Err(unsupported());
    }
    let mut inputs = vec![source(&table.relation, catalog, 0)?];
    if let Some(join) = table.joins.first() {
        if join.global {
            return Err(unsupported());
        }
        let right = source(&join.relation, catalog, inputs[0].schema.columns().len())?;
        if inputs[0].id == right.id {
            return Err(unsupported());
        }
        if inputs[0].qualifier == right.qualifier {
            return Err(Error::new(
                "DUPLICATE_ALIAS",
                "input qualifiers must be distinct",
            ));
        }
        inputs.push(right);
    }
    let mut b = Binder {
        inputs,
        null_extend_right: false,
        nodes: 0,
        sql,
    };
    let join = if let Some(join) = table.joins.first() {
        let (kind, on) = match &join.join_operator {
            a::JoinOperator::Join(a::JoinConstraint::On(on))
            | a::JoinOperator::Inner(a::JoinConstraint::On(on)) => (JoinKind::Inner, on),
            a::JoinOperator::Left(a::JoinConstraint::On(on))
            | a::JoinOperator::LeftOuter(a::JoinConstraint::On(on)) => (JoinKind::Left, on),
            _ => return Err(unsupported()),
        };
        let a::Expr::BinaryOp {
            left,
            op: a::BinaryOperator::Eq,
            right,
        } = on
        else {
            return Err(unsupported());
        };
        b.tick(1)?;
        let (l, lc) = b.column(left)?;
        let (r, rc) = b.column(right)?;
        let cut = b.inputs[1].offset;
        if (l < cut) == (r < cut) {
            return Err(unsupported());
        }
        if lc.data_type != rc.data_type {
            return Err(Error::new("TYPE_MISMATCH", "join key types differ"));
        }
        b.null_extend_right = kind == JoinKind::Left;
        let (left, right) = if l < cut { (l, r) } else { (r, l) };
        Some(Join { left, right, kind })
    } else {
        None
    };
    let mut rolling = None;
    let predicate = if let Some(expr) = &select.selection {
        b.rolling_predicate(expr, &mut rolling, 0)?
    } else {
        None
    };
    let a::GroupByExpr::Expressions(groups, modifiers) = &select.group_by else {
        return Err(unsupported());
    };
    if !modifiers.is_empty() {
        return Err(unsupported());
    }
    let mut group_by = Vec::new();
    let mut window = None;
    for group in groups {
        b.tick(0)?;
        if let Some(tumble) = b.tumble(group).map_err(|error| b.at(group, error))? {
            if window.replace(tumble).is_some() {
                return Err(unsupported());
            }
            group_by.insert(0, tumble.group_column);
            continue;
        }
        let index = b.column(group)?.0;
        if !group_by.contains(&index) {
            group_by.push(index);
        }
    }
    if window.is_some() && rolling.is_some() {
        return Err(unsupported());
    }
    let mut outputs = Vec::new();
    let mut output_schema = Vec::new();
    let mut names = BTreeSet::new();
    let mut window_projected = false;
    for item in &select.projection {
        b.tick(0)?;
        let (expr, alias) = match item {
            a::SelectItem::UnnamedExpr(expr) => (expr, None),
            a::SelectItem::ExprWithAlias { expr, alias } => (expr, Some(ident(alias)?)),
            _ => return Err(unsupported()),
        };
        let (output, col) = if let Some(tumble) =
            b.tumble(expr).map_err(|error| b.at(expr, error))?
        {
            if window != Some(tumble) || window_projected {
                return Err(unsupported());
            }
            let name = alias.ok_or_else(|| {
                Error::new(
                    "EXPRESSION_ALIAS_REQUIRED",
                    "give the window start a unique output alias",
                )
            })?;
            window_projected = true;
            (
                Output::Column(tumble.group_column),
                Column {
                    name,
                    data_type: DataType::TimestampUtc,
                    nullable: false,
                },
            )
        } else if let a::Expr::Function(f) = expr {
            let name = alias.ok_or_else(|| {
                Error::new(
                    "AGGREGATE_ALIAS_REQUIRED",
                    "aggregate needs a unique output alias",
                )
            })?;
            let (output, data_type, nullable) = b.aggregate(f).map_err(|err| b.at(expr, err))?;
            (
                output,
                Column {
                    name,
                    data_type,
                    nullable,
                },
            )
        } else if arithmetic_operand(expr) {
            let value = b.scalar(expr, None, 1)?;
            let name = alias.ok_or_else(|| {
                Error::new(
                    "EXPRESSION_ALIAS_REQUIRED",
                    "give the decimal expression a unique output alias",
                )
            })?;
            let column = Column {
                name,
                data_type: value.data_type,
                nullable: value.nullable,
            };
            (Output::Expression(Box::new(value)), column)
        } else {
            let (index, mut col) = b.column(expr)?;
            if let Some(alias) = alias {
                col.name = alias;
            }
            (Output::Column(index), col)
        };
        if !names.insert(col.name.clone()) {
            return Err(Error::new(
                "DUPLICATE_OUTPUT",
                "output names must be unique",
            ));
        }
        outputs.push(output);
        output_schema.push(col);
    }
    let has_aggregate = outputs
        .iter()
        .any(|o| matches!(o, Output::Aggregate { .. }));
    let distinct = select.distinct.is_some();
    if window.is_some() && !window_projected {
        return Err(unsupported());
    }
    if (distinct || has_aggregate || !group_by.is_empty())
        && outputs
            .iter()
            .any(|output| matches!(output, Output::Expression(_)))
    {
        return Err(unsupported());
    }
    if distinct {
        if has_aggregate || !group_by.is_empty() {
            return Err(unsupported());
        }
        for output in &outputs {
            if let Output::Column(index) = output
                && !group_by.contains(index)
            {
                group_by.push(*index);
            }
        }
    } else if (!group_by.is_empty() && !has_aggregate)
        || (has_aggregate
            && outputs
                .iter()
                .any(|o| matches!(o,Output::Column(i) if !group_by.contains(i))))
    {
        return Err(Error::new(
            "INVALID_GROUPING",
            "nonaggregate outputs must be grouped and GROUP BY needs an aggregate",
        ));
    }
    Ok(Plan {
        inputs: b.inputs,
        join,
        predicate,
        group_by,
        window: window.map(Box::new),
        rolling: rolling.map(Box::new),
        distinct,
        outputs,
        output_schema,
    })
}
