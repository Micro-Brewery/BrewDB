//! State for the legacy bitstring aggregate, retained until the aggregate family migration.
use brew_common::{Error, Result, Value, bit};
const MAX_BITS: u128 = 1_000_000_000;
/// A group of `bitstring_agg(x, min, max)`: a bit for each whole number from `min` to `max`, set
/// for the ones that came up.
#[derive(Debug, Clone, Default)]
pub(crate) struct Gathered {
    /// The bits so far and the smallest number they stand for, once a row has come.
    bits: Option<(Vec<u8>, i128)>,
}

impl Gathered {
    /// Sets the bit of a value that is not null, taking the range from the first row's `min` and
    /// `max`.
    pub(crate) fn update(&mut self, value: &Value, bounds: &[Value]) -> Result<()> {
        let n = number(value)?;
        if self.bits.is_none() {
            let [min, max] = bounds else {
                return Err(Error::binder(
                    "Could not retrieve required statistics. Alternatively, try by providing the \
                     statistics explicitly: BITSTRING_AGG(col, min, max) ",
                ));
            };
            if min.is_null() || max.is_null() {
                return Err(Error::binder(
                    "Could not retrieve required statistics. Alternatively, try by providing the \
                     statistics explicitly: BITSTRING_AGG(col, min, max) ",
                ));
            }
            let (low, high) = (number(min)?, number(max)?);
            if low > high {
                return Err(Error::invalid_input(format!(
                    "Invalid explicit bitstring range: Minimum ({min}) > maximum ({max})"
                )));
            }
            let range = high.abs_diff(low).saturating_add(1);
            if range > MAX_BITS {
                return Err(Error::out_of_range(format!(
                    "The range between min and max value ({min} <-> {max}) is too large for \
                     bitstring aggregation"
                )));
            }
            self.bits = Some((bit::zeros(range as usize), low));
        }
        let Some((bits, low)) = &mut self.bits else { unreachable!("set above") };
        let at = n.checked_sub(*low).and_then(|at| usize::try_from(at).ok());
        match at.filter(|&at| at < bit::len(bits)) {
            Some(at) => {
                bit::set(bits, at, true);
                Ok(())
            }
            None => {
                let high = *low + bit::len(bits) as i128 - 1;
                Err(Error::out_of_range(format!(
                    "Value {value} is outside of provided min and max range ({low} <-> {high})"
                )))
            }
        }
    }

    /// Takes in the bits of another group of the same call.
    pub(crate) fn combine(&mut self, other: &Self) {
        match (&mut self.bits, &other.bits) {
            (_, None) => {}
            (None, Some(_)) => self.bits.clone_from(&other.bits),
            (Some((mine, _)), Some((theirs, _))) => {
                for (byte, their) in mine[1..].iter_mut().zip(&theirs[1..]) {
                    *byte |= their;
                }
            }
        }
    }

    /// The bits, or null for a group that saw no rows.
    pub(crate) fn finish(&self) -> Value {
        self.bits.as_ref().map_or(Value::Null, |(bits, _)| Value::Bit(bits.clone()))
    }
}

/// A whole number of any width as an `i128`, which every `bitstring_agg` input fits except the
/// top half of `UHUGEINT`.
fn number(value: &Value) -> Result<i128> {
    brew_functions_common::number::integral(value).ok_or_else(|| {
        Error::out_of_range(format!("Value {value} is too large for bitstring aggregation"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bits(text: &str) -> Value {
        Value::Bit(bit::from_text(text).unwrap())
    }
    #[test]
    fn bitstring_agg_sets_a_bit_per_value_between_the_bounds() {
        let mut group = Gathered::default();
        let bounds = [Value::Integer(1), Value::Integer(10)];
        for n in [1, 3, 10, 3] {
            group.update(&Value::Integer(n), &bounds).unwrap();
        }
        assert_eq!(group.finish().to_string(), "1010000001");
        let error = group.update(&Value::Integer(11), &bounds).unwrap_err();
        assert_eq!(error.message(), "Value 11 is outside of provided min and max range (1 <-> 10)");
        assert_eq!(Gathered::default().finish(), Value::Null);
    }
}
