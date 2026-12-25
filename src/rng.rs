//! SplitMix64. Every random choice in a run comes from an explicit stream.

#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    /// Uniform over the inclusive interval, including the full u64 domain.
    pub fn range(&mut self, min: u64, max: u64) -> u64 {
        assert!(min <= max);
        let width = (max - min).wrapping_add(1);
        if width == 0 {
            return self.next_u64();
        }
        let threshold = width.wrapping_neg() % width;
        loop {
            let x = self.next_u64();
            if x >= threshold {
                return min + x % width;
            }
        }
    }

    pub fn chance(&mut self, probability: f64) -> bool {
        assert!((0.0..=1.0).contains(&probability));
        let sample = (self.next_u64() >> 11) as f64;
        sample < probability * ((1_u64 << 53) as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitmix64_reference_stream_from_zero() {
        let mut rng = Rng::new(0);
        assert_eq!(rng.next_u64(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(rng.next_u64(), 0x6e78_9e6a_a1b9_65f4);
        assert_eq!(rng.next_u64(), 0x06c4_5d18_8009_454f);
    }

    #[test]
    fn ranges_cover_the_endpoints_and_full_word() {
        let mut rng = Rng::new(u64::MAX);
        let mut copy = rng.clone();
        assert_eq!(rng.range(0, u64::MAX), copy.next_u64());
        assert_eq!(rng.range(u64::MAX, u64::MAX), u64::MAX);
        let mut seen = [false; 7];
        for _ in 0..200 {
            seen[(rng.range(u64::MAX - 6, u64::MAX) - (u64::MAX - 6)) as usize] = true;
        }
        assert_eq!(seen, [true; 7]);
    }

    #[test]
    fn probability_boundaries_and_repeatability() {
        let mut a = Rng::new(91);
        let mut b = a.clone();
        let draws: Vec<_> = (0..128).map(|_| a.chance(0.28)).collect();
        assert_eq!(draws, (0..128).map(|_| b.chance(0.28)).collect::<Vec<_>>());
        assert!(draws.contains(&true) && draws.contains(&false));
        for _ in 0..128 {
            assert!(!a.chance(0.0));
            assert!(a.chance(1.0));
        }
    }
}
