use crate::{Column, DataType, Identifier, Schema, Value};
use serde::Serialize;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Input {
    pub id: String,
    pub name: Identifier,
    pub qualifier: Identifier,
    pub schema: Schema,
    pub offset: usize,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Join {
    pub left: usize,
    pub right: usize,
    #[serde(skip_serializing_if = "JoinKind::is_inner")]
    pub kind: JoinKind,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinKind {
    Inner,
    Left,
}
impl JoinKind {
    fn is_inner(&self) -> bool {
        *self == Self::Inner
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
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
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Expr {
    pub kind: ExprKind,
    pub data_type: DataType,
    pub nullable: bool,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum AggregateKind {
    Count,
    Sum,
    CountDistinct,
    Min,
    Max,
}
impl AggregateKind {
    pub(crate) fn counts_values(self) -> bool {
        matches!(self, Self::CountDistinct | Self::Min | Self::Max)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Output {
    Column(usize),
    Aggregate {
        kind: AggregateKind,
        column: Option<usize>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Plan {
    pub inputs: Vec<Input>,
    pub join: Option<Join>,
    pub predicate: Option<Expr>,
    pub group_by: Vec<usize>,
    #[serde(skip_serializing_if = "is_false")]
    pub distinct: bool,
    pub outputs: Vec<Output>,
    pub output_schema: Vec<Column>,
}

fn is_false(value: &bool) -> bool {
    !value
}

impl Plan {
    pub(crate) fn uses_group_state(&self) -> bool {
        self.distinct
            || self
                .outputs
                .iter()
                .any(|output| matches!(output, Output::Aggregate { .. }))
    }

    pub(crate) fn uses_counted_state(&self) -> bool {
        self.distinct
            || self.outputs.iter().any(|output| {
                matches!(output,
                    Output::Aggregate { kind, .. } if kind.counts_values()
                )
            })
    }

    pub(crate) fn semantic_version(&self) -> &'static str {
        if self.uses_counted_state() {
            "3"
        } else if self
            .join
            .as_ref()
            .is_some_and(|join| join.kind == JoinKind::Left)
        {
            "2"
        } else {
            "1"
        }
    }
}
