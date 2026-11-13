use crate::{Column, DataType, Identifier, Schema, Value};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Input {
    pub id: String,
    pub name: Identifier,
    pub qualifier: Identifier,
    pub schema: Schema,
    pub offset: usize,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Join {
    pub left: usize,
    pub right: usize,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BinaryOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Expr {
    pub kind: ExprKind,
    pub data_type: DataType,
    pub nullable: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExprKind {
    Column(usize),
    Literal(Value),
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Not(Box<Expr>),
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateKind {
    Count,
    Sum,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Output {
    Column(usize),
    Aggregate {
        kind: AggregateKind,
        column: Option<usize>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Plan {
    pub inputs: Vec<Input>,
    pub join: Option<Join>,
    pub predicate: Option<Expr>,
    pub group_by: Vec<usize>,
    pub outputs: Vec<Output>,
    pub output_schema: Vec<Column>,
}
