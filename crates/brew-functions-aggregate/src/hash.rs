//! Aggregate sketch state; value hashing is shared computation.
use brew_common::Value;
#[cfg(test)]
use brew_functions_common::hash::hash_all;
pub(crate) use brew_functions_common::hash::{bytes, hash};
/// The sketch `approx_count_distinct` keeps: the pin's HyperLogLog with 1024 registers, which
/// estimates the same count from the same values in any order.
#[derive(Debug, Clone)]
pub(crate) struct Sketch {
    registers: Box<[u8; REGISTERS]>,
}

const PRECISION: u32 = 10;
const REGISTERS: usize = 1 << PRECISION;
const Q: usize = 64 - PRECISION as usize;

impl Default for Sketch {
    fn default() -> Self {
        Self { registers: Box::new([0; REGISTERS]) }
    }
}

impl Sketch {
    /// Counts a value that is not null.
    pub(crate) fn insert(&mut self, value: &Value) {
        self.insert_hash(hash(value));
    }

    pub(crate) fn insert_hash(&mut self, h: u64) {
        #[expect(clippy::cast_possible_truncation, reason = "masked to the register count")]
        let at = (h & (REGISTERS as u64 - 1)) as usize;
        let rest = (h >> PRECISION) | (1 << Q);
        #[expect(clippy::cast_possible_truncation, reason = "at most 55")]
        let run = rest.trailing_zeros() as u8 + 1;
        let register = &mut self.registers[at];
        *register = (*register).max(run);
    }

    pub(crate) fn combine(&mut self, other: &Self) {
        for (mine, theirs) in self.registers.iter_mut().zip(other.registers.iter()) {
            *mine = (*mine).max(*theirs);
        }
    }

    /// The estimate, by Ertl's improved estimator as the pin writes it.
    #[expect(clippy::cast_possible_truncation, reason = "the estimate is rounded to a count")]
    pub(crate) fn count(&self) -> i64 {
        let mut counts = [0_u32; Q + 2];
        for &register in self.registers.iter() {
            counts[usize::from(register)] += 1;
        }
        let m = REGISTERS as f64;
        let mut z = m * tau((m - f64::from(counts[Q])) / m);
        for k in (1..=Q).rev() {
            z += f64::from(counts[k]);
            z *= 0.5;
        }
        z += m * sigma(f64::from(counts[0]) / m);
        (0.721_347_520_444_481_7 * m * m / z).round() as i64
    }
}

#[expect(clippy::float_cmp, reason = "the series stops when a step no longer changes it")]
fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let (mut y, mut z) = (1.0, x);
    loop {
        x *= x;
        let before = z;
        z += x * y;
        y += y;
        if before == z {
            return z;
        }
    }
}

#[expect(clippy::float_cmp, reason = "the series stops when a step no longer changes it")]
fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let (mut y, mut z) = (1.0, 1.0 - x);
    loop {
        x = x.sqrt();
        let before = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;
        if before == z {
            return z / 3.0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_hash_to_what_the_pin_answers() {
        assert_eq!(hash(&Value::Integer(1)), 4_717_996_019_076_358_352);
        assert_eq!(hash(&Value::TinyInt(-1)), 4_739_667_815_145_166_545);
        assert_eq!(hash(&Value::Integer(-1)), 4_739_667_815_145_166_545);
        assert_eq!(hash(&Value::Boolean(true)), 4_717_996_019_076_358_352);
        assert_eq!(hash(&Value::Null), 13_787_848_793_156_543_929);
        assert_eq!(hash(&Value::Varchar(String::new())), 5_104_928_228_550_385_088);
        assert_eq!(hash(&Value::Varchar("a".into())), 12_561_829_011_207_016_135);
        assert_eq!(hash(&Value::Varchar("abcdefgh".into())), 10_586_210_142_991_718_607);
        assert_eq!(hash(&Value::Varchar("abcdefghijkl".into())), 5_942_002_808_662_391_075);
        assert_eq!(
            hash(&Value::Varchar("abcdefghijklmnopqrstu".into())),
            13_398_964_232_280_677_830
        );
        assert_eq!(hash(&Value::Double(1.5)), 1_706_605_666_616_485_939);
        assert_eq!(hash(&Value::Double(-0.0)), 0);
        assert_eq!(hash(&Value::Float(1.5)), 877_323_241_837_685_928);
        assert_eq!(hash(&Value::Double(f64::NAN)), 9_170_934_016_072_976_158);
        assert_eq!(hash(&Value::HugeInt(-1)), 0);
        assert_eq!(hash(&Value::Date(18_262)), 3_044_828_828_311_488_314);
        let interval = Value::Interval { months: 0, days: 40, micros: 0 };
        assert_eq!(hash(&interval), 994_387_204_874_416_290);
        for width in [4, 18, 30] {
            let decimal = Value::Decimal { unscaled: 125, width, scale: 2 };
            assert_eq!(hash(&decimal), 7_973_991_464_578_470_583);
        }
    }

    #[test]
    fn nesting_folds_into_one_hash_the_way_the_pin_does() {
        let list = |values: Vec<Value>| Value::List { element: values[0].logical_type(), values };
        let ints = |ns: &[i32]| list(ns.iter().copied().map(Value::Integer).collect());
        assert_eq!(hash(&ints(&[1, 2, 3])), 12_722_334_483_198_565_868);
        assert_eq!(hash(&list(vec![ints(&[1, 2]), ints(&[3])])), 12_722_334_483_198_565_868);
        assert_eq!(hash_all(&[Value::Integer(1), ints(&[2, 3])]), 12_722_334_483_198_565_868);
        let pair =
            Value::Struct(vec![("a".into(), Value::Integer(1)), ("b".into(), Value::Integer(2))]);
        assert_eq!(hash(&pair), 6_530_802_887_144_669_425);
        assert_eq!(hash_all(&[Value::Integer(1), Value::Null]), 17_970_267_147_294_058_266);
    }

    #[test]
    fn the_sketch_estimates_what_the_pin_does() {
        let mut sketch = Sketch::default();
        assert_eq!(sketch.count(), 0);
        for n in 0..1000 {
            sketch.insert(&Value::BigInt(n));
        }
        assert_eq!(sketch.count(), 978);
    }
}
