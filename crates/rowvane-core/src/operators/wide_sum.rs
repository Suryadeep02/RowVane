use crate::{Error, Result};

// A weighted i128 term may exceed i128 before its group is rounded.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd)]
struct Magnitude {
    high: u128,
    low: u128,
}

impl Magnitude {
    fn product(a: u128, b: u128) -> Self {
        let mask = u128::from(u64::MAX);
        let low = (a & mask) * (b & mask);
        let cross_a = (a >> 64) * (b & mask);
        let cross_b = (a & mask) * (b >> 64);
        let middle = (low >> 64) + (cross_a & mask) + (cross_b & mask);
        Self {
            high: (a >> 64) * (b >> 64) + (cross_a >> 64) + (cross_b >> 64) + (middle >> 64),
            low: (middle << 64) | (low & mask),
        }
    }

    fn add(self, other: Self) -> Result<Self> {
        let (low, carry) = self.low.overflowing_add(other.low);
        let high = self
            .high
            .checked_add(other.high)
            .and_then(|high| high.checked_add(u128::from(carry)))
            .ok_or_else(overflow)?;
        Ok(Self { high, low })
    }

    fn subtract(self, other: Self) -> Self {
        let (low, borrow) = self.low.overflowing_sub(other.low);
        Self {
            high: self.high - other.high - u128::from(borrow),
            low,
        }
    }

    fn divide(self, divisor: u128) -> Result<(u128, u128)> {
        debug_assert!((1..=i128::MAX as u128).contains(&divisor));
        if self.high == 0 {
            return Ok((self.low / divisor, self.low % divisor));
        }
        if self.high >= divisor {
            return Err(overflow());
        }
        let mut remainder = self.high;
        let mut quotient = 0;
        for bit in (0..128).rev() {
            // The divisor is a positive i128 count, so doubling the remainder fits.
            remainder = (remainder << 1) | ((self.low >> bit) & 1);
            if remainder >= divisor {
                remainder -= divisor;
                quotient |= 1u128 << bit;
            }
        }
        Ok((quotient, remainder))
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct WideSum {
    magnitude: Magnitude,
    negative: bool,
}

impl WideSum {
    pub(super) fn add_product(&mut self, value: i128, weight: i128) -> Result<()> {
        let term = Magnitude::product(value.unsigned_abs(), weight.unsigned_abs());
        if term == Magnitude::default() {
            return Ok(());
        }
        let negative = (value < 0) != (weight < 0);
        if self.is_zero() {
            *self = Self {
                magnitude: term,
                negative,
            };
        } else if self.negative == negative {
            self.magnitude = self.magnitude.add(term)?;
        } else if self.magnitude >= term {
            self.magnitude = self.magnitude.subtract(term);
            self.negative &= !self.is_zero();
        } else {
            self.magnitude = term.subtract(self.magnitude);
            self.negative = negative;
        }
        Ok(())
    }

    pub(super) fn is_zero(self) -> bool {
        self.magnitude == Magnitude::default()
    }

    pub(super) fn as_signed(self) -> Result<i128> {
        if self.magnitude.high != 0 {
            return Err(overflow());
        }
        self.signed(self.magnitude.low)
    }

    pub(super) fn average_work(self, count: i128) -> u64 {
        4 + 128 * u64::from(self.magnitude.high != 0)
            + 128 * u64::from(count.unsigned_abs() > u128::MAX / 1_000_000)
    }

    pub(super) fn average(self, count: i128, scale_increase: u8) -> Result<i128> {
        if count <= 0 {
            return Err(Error::new(
                "INVARIANT_VIOLATION",
                "average count must be positive",
            ));
        }
        let divisor = count as u128;
        let factor = 10u128.pow(scale_increase.into());
        let (whole, remainder) = self.magnitude.divide(divisor)?;
        let (fraction, remainder) = Magnitude::product(remainder, factor).divide(divisor)?;
        let scaled = whole
            .checked_mul(factor)
            .and_then(|scaled| scaled.checked_add(fraction))
            .ok_or_else(overflow)?;
        let halfway = remainder * 2;
        let round_up = halfway > divisor || (halfway == divisor && scaled % 2 != 0);
        self.signed(
            scaled
                .checked_add(u128::from(round_up))
                .ok_or_else(overflow)?,
        )
    }

    fn signed(self, magnitude: u128) -> Result<i128> {
        let magnitude = i128::try_from(magnitude).map_err(|_| overflow())?;
        Ok(if self.negative { -magnitude } else { magnitude })
    }
}

fn overflow() -> Error {
    Error::new(
        "NUMERIC_OVERFLOW",
        "fixed-scale aggregate exceeds its numeric range",
    )
}
