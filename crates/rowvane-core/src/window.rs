use crate::{Error, Result};
use serde::{Serialize, Serializer};
use std::fmt::Display;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct TumblingWindow {
    #[serde(serialize_with = "string")]
    width: u64,
    #[serde(serialize_with = "string")]
    origin: i64,
    #[serde(serialize_with = "string")]
    lateness: u64,
    #[serde(serialize_with = "string")]
    retention: u64,
}

fn string<T: Display, S: Serializer>(
    value: &T,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WindowBounds {
    pub start: i64,
    pub end: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowPhase {
    Open,
    Final,
    Expired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct RollingWindow {
    #[serde(serialize_with = "string")]
    horizon: u64,
    #[serde(serialize_with = "string")]
    future: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RollingPhase {
    Expired,
    Active,
    Future,
    TooFarAhead,
}

impl RollingWindow {
    pub fn new(horizon: u64, future: u64) -> Result<Self> {
        if horizon == 0 {
            return Err(Error::new(
                "INVALID_WINDOW",
                "rolling horizon must be positive",
            ));
        }
        Ok(Self { horizon, future })
    }

    pub fn phase(self, instant: i64, clock: i64) -> RollingPhase {
        let instant = i128::from(instant);
        if instant <= self.lower_boundary(clock) {
            RollingPhase::Expired
        } else if instant <= i128::from(clock) {
            RollingPhase::Active
        } else if instant <= i128::from(clock) + i128::from(self.future) {
            RollingPhase::Future
        } else {
            RollingPhase::TooFarAhead
        }
    }

    pub(crate) fn lower_boundary(self, clock: i64) -> i128 {
        i128::from(clock) - i128::from(self.horizon)
    }
}

impl TumblingWindow {
    pub(crate) fn retains_no_more_than(self, previous: Self) -> bool {
        self.width == previous.width
            && self.origin == previous.origin
            && self.retention <= previous.retention
    }
    pub fn new(width: u64, origin: i64, lateness: u64, retention: u64) -> Result<Self> {
        if width == 0 || retention < lateness {
            return Err(Error::new(
                "INVALID_WINDOW",
                "window width must be positive and retention must cover allowed lateness",
            ));
        }
        Ok(Self {
            width,
            origin,
            lateness,
            retention,
        })
    }

    pub fn bounds(self, instant: i64) -> Result<WindowBounds> {
        let width = i128::from(self.width);
        let origin = i128::from(self.origin);
        let index = (i128::from(instant) - origin).div_euclid(width);
        let start = origin + index * width;
        let end = start + width;
        let range = |value: i128| {
            i64::try_from(value).map_err(|_| {
                Error::new(
                    "WINDOW_RANGE",
                    "window boundary exceeds the UTC microsecond range",
                )
            })
        };
        Ok(WindowBounds {
            start: range(start)?,
            end: range(end)?,
        })
    }

    pub fn phase(self, window: WindowBounds, watermark: Option<i64>) -> WindowPhase {
        let Some(watermark) = watermark else {
            return WindowPhase::Open;
        };
        let elapsed = i128::from(watermark) - i128::from(window.end);
        if elapsed >= i128::from(self.retention) {
            WindowPhase::Expired
        } else if elapsed >= i128::from(self.lateness) {
            WindowPhase::Final
        } else {
            WindowPhase::Open
        }
    }
}
