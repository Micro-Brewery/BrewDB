//! PCG32 algorithm and an explicitly owned generator. No SQL/session name lookup.
use std::sync::{Mutex, PoisonError};
#[derive(Debug)]
pub struct Pcg32 {
    state: u64,
}

const MULTIPLIER: u64 = 6_364_136_223_846_793_005;
const INCREMENT: u64 = 1_442_695_040_888_963_407;

impl Pcg32 {
    pub fn seeded(seed: u64) -> Self {
        Self { state: Self::bump(seed.wrapping_add(INCREMENT)) }
    }

    pub fn bump(state: u64) -> u64 {
        state.wrapping_mul(MULTIPLIER).wrapping_add(INCREMENT)
    }

    #[expect(clippy::cast_possible_truncation, reason = "the output is the low 32 bits by design")]
    pub fn next32(&mut self) -> u32 {
        let old = self.state;
        self.state = Self::bump(old);
        let shifted = (((old >> 18) ^ old) >> 27) as u32;
        shifted.rotate_right((old >> 59) as u32)
    }

    pub fn next64(&mut self) -> u64 {
        (u64::from(self.next32()) << 32) | u64::from(self.next32())
    }

    /// A double in `[0, 1)` from sixty four bits, which is `std::ldexp(bits, -64)` on the pin.
    #[expect(clippy::cast_precision_loss, reason = "the rounding is the pin's too")]
    pub fn double(&mut self) -> f64 {
        self.next64() as f64 * (-64f64).exp2()
    }
}

pub fn entropy() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u32(std::process::id());
    if let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        hasher.write_u128(now.as_nanos());
    }
    hasher.finish()
}
#[derive(Debug, Default)]
pub struct Generator {
    seeded: Mutex<Option<Pcg32>>,
    unseeded: Mutex<Option<Pcg32>>,
}
impl Generator {
    pub fn next64(&self) -> u64 {
        self.seeded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| Pcg32::seeded(entropy()))
            .next64()
    }
    pub fn seed(&self, seed: u64) {
        *self.seeded.lock().unwrap_or_else(PoisonError::into_inner) = Some(Pcg32::seeded(seed));
    }
    /// Uniform modulo draw from the stream unaffected by seed(), retained for array sampling.
    pub fn unseeded_up_to(&self, bound: u64) -> u64 {
        let drawn = self
            .unseeded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| Pcg32::seeded(entropy()))
            .next64();
        match bound.checked_add(1) {
            Some(span) => drawn % span,
            None => drawn,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn source() -> Generator {
        Generator {
            seeded: Mutex::new(Some(Pcg32::seeded(7))),
            unseeded: Mutex::new(Some(Pcg32::seeded(11))),
        }
    }
    #[test]
    fn reseeding_and_sampling_do_not_advance_each_others_stream() {
        let first = source();
        let control = source();
        for seed in 0..20 {
            first.seed(seed);
            first.next64();
            assert_eq!(first.unseeded_up_to(100), control.unseeded_up_to(100));
        }
        first.seed(7);
        control.seed(7);
        for _ in 0..20 {
            first.unseeded_up_to(u64::MAX);
            assert_eq!(first.next64(), control.next64());
        }
    }
    #[test]
    fn sampling_in_one_owner_does_not_move_another_owner() {
        let first = source();
        let second = source();
        let control = source();
        for _ in 0..10 {
            first.unseeded_up_to(100);
        }
        for _ in 0..20 {
            assert_eq!(second.unseeded_up_to(u64::MAX), control.unseeded_up_to(u64::MAX));
        }
    }
}
