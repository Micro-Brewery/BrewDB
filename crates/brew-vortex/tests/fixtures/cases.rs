//! Shared input rules only. Each engine builds and checks its own vectors.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Case {
    pub(crate) rows: usize,
    pub(crate) width: u32,
    pub(crate) seed: u64,
}

impl Case {
    pub(crate) fn name(self) -> String {
        if self.seed == 38 {
            "packed".into()
        } else {
            format!("r{}-w{}-s{}", self.rows, self.width, self.seed)
        }
    }

    // Xorshift64 with fixed endpoints to exercise exactly the requested width.
    fn values(self, width: u32, mut state: u64) -> impl Iterator<Item = u64> {
        let mask = (1u64 << width) - 1;
        (0..self.rows).map(move |i| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            match i {
                0 => 0,
                1 => mask,
                _ => state & mask,
            }
        })
    }

    pub(crate) fn a(self) -> Vec<u32> {
        self.values(self.width.min(31), self.seed)
            .map(|v| v as u32)
            .collect()
    }

    pub(crate) fn b(self) -> Vec<u64> {
        self.values(self.width, self.seed ^ 0xa076_1d64_78bd_642f)
            .collect()
    }
}

pub(crate) fn cases(full: bool) -> Vec<Case> {
    let mut out = vec![Case {
        rows: 1025,
        width: 7,
        seed: 38,
    }];
    for (i, rows) in [
        0, 1, 7, 8, 9, 63, 64, 65, 1023, 1024, 1025, 8191, 8192, 8193, 65535, 65536,
    ]
    .into_iter()
    .enumerate()
    {
        out.push(Case {
            rows,
            width: (i as u32 * 17 % 63) + 1,
            seed: 100 + i as u64,
        });
    }
    if full {
        // Full blocks keep even the widest packed payload smaller than plain.
        for width in 1..=63 {
            out.push(Case {
                rows: 2048,
                width,
                seed: 200 + u64::from(width),
            });
        }
    }
    out
}
