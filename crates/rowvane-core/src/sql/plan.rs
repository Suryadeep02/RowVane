use crate::{
    Column, DataType, Error, Identifier, Result, Row, Schema, Value,
    window::{RollingWindow, TumblingWindow, WindowBounds},
};
use serde::{Deserialize, Serialize};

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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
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
    Add,
    Subtract,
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
    Avg,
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
    Expression(Box<Expr>),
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window: Option<Box<WindowPlan>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rolling: Option<Box<RollingPlan>>,
    #[serde(skip_serializing_if = "is_false")]
    pub distinct: bool,
    pub outputs: Vec<Output>,
    pub output_schema: Vec<Column>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct WindowPlan {
    pub input_column: usize,
    pub group_column: usize,
    pub geometry: TumblingWindow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct RollingPlan {
    pub input_column: usize,
    pub geometry: RollingWindow,
}

impl WindowPlan {
    pub(crate) fn bounds(self, row: &Row) -> Result<WindowBounds> {
        let Some(Value::TimestampUtc(Some(instant))) = row.get(self.input_column) else {
            return Err(Error::new(
                "INVALID_WINDOW",
                "window needs a non-null UTC timestamp",
            ));
        };
        self.geometry.bounds(*instant)
    }
}

fn is_false(value: &bool) -> bool {
    !value
}

impl Plan {
    pub(crate) fn input_type(&self, index: usize) -> Option<DataType> {
        self.inputs.iter().find_map(|input| {
            let local = index.checked_sub(input.offset)?;
            input
                .schema
                .columns()
                .get(local)
                .map(|column| column.data_type)
        })
    }

    pub(crate) fn uses_decimal_semantics(&self) -> bool {
        self.inputs
            .iter()
            .flat_map(|input| input.schema.columns())
            .chain(&self.output_schema)
            .any(|column| matches!(column.data_type, DataType::Decimal(_)))
    }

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
        if self.rolling.is_some() {
            "9"
        } else if self.window.is_some() {
            "7"
        } else if self
            .inputs
            .iter()
            .flat_map(|input| input.schema.columns())
            .any(|column| column.data_type == DataType::TimestampUtc)
        {
            "5"
        } else if self.uses_decimal_semantics() {
            "4"
        } else if self.uses_counted_state() {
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
