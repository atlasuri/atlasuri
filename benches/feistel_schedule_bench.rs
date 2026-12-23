use atlasuri::engine::data_source::SamplingMode;
use atlasuri::engine::feistel::FeistelSchedule;
use hotpath::criterion::{Criterion, criterion_group, criterion_main};
use rand::SeedableRng as _;
use rand::seq::SliceRandom as _;
use rand_chacha::ChaCha8Rng;
use std::hint::black_box;

struct LegacyBoundedSchedule {
    sampled_rows: Vec<usize>,
    bounded_order: Vec<u32>,
}

impl LegacyBoundedSchedule {
    fn new(total_rows: usize, sample_size: usize, max_uses: u8, seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let sampled_rows = if sample_size < total_rows {
            rand::seq::index::sample(&mut rng, total_rows, sample_size).into_vec()
        } else {
            (0..total_rows).collect()
        };
        let n = sampled_rows.len();
        let total = n * usize::from(max_uses);
        let mut deck = Vec::with_capacity(total);
        let n_u32 = u32::try_from(n).expect("sampled_len fits u32");
        for _ in 0..max_uses {
            deck.extend(0..n_u32);
        }
        deck.shuffle(&mut rng);
        Self {
            sampled_rows,
            bounded_order: deck,
        }
    }

    #[inline]
    fn row_at(&self, cursor: u64) -> Option<usize> {
        let idx = usize::try_from(cursor).ok()?;
        let slot = *self.bounded_order.get(idx)? as usize;
        self.sampled_rows.get(slot).copied()
    }
}

fn legacy_epoch_shuffle(n: usize, seed: u64, epoch: u64) -> Vec<u32> {
    let n_u32 = u32::try_from(n).expect("n fits u32");
    let mut order: Vec<u32> = (0..n_u32).collect();
    let epoch_seed = seed ^ epoch.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut rng = ChaCha8Rng::seed_from_u64(epoch_seed);
    order.shuffle(&mut rng);
    order
}

fn bench_schedule_build(c: &mut Criterion) {
    let mut group = c.benchmark_group("schedule_build");

    group.bench_function("feistel_build_100k_k50k_u3", |b| {
        b.iter(|| {
            black_box(
                FeistelSchedule::new(
                    black_box(100_000),
                    SamplingMode::Shuffle,
                    Some(50_000),
                    Some(3),
                    42,
                )
                .unwrap(),
            )
        });
    });

    group.bench_function("legacy_chacha8_build_100k_k50k_u3", |b| {
        b.iter(|| {
            black_box(LegacyBoundedSchedule::new(
                black_box(100_000),
                50_000,
                3,
                42,
            ))
        });
    });

    group.bench_function("feistel_build_1m_k200k_u1", |b| {
        b.iter(|| {
            black_box(
                FeistelSchedule::new(
                    black_box(1_000_000),
                    SamplingMode::Shuffle,
                    Some(200_000),
                    Some(1),
                    99,
                )
                .unwrap(),
            )
        });
    });

    group.bench_function("legacy_chacha8_build_1m_k200k_u1", |b| {
        b.iter(|| {
            black_box(LegacyBoundedSchedule::new(
                black_box(1_000_000),
                200_000,
                1,
                99,
            ))
        });
    });

    group.finish();
}

fn bench_schedule_dispatch(c: &mut Criterion) {
    let mut group = c.benchmark_group("schedule_dispatch_10k");

    let feistel_bounded =
        FeistelSchedule::new(100_000, SamplingMode::Shuffle, Some(50_000), Some(3), 42).unwrap();
    let legacy_bounded = LegacyBoundedSchedule::new(100_000, 50_000, 3, 42);

    group.bench_function("feistel_bounded_10k_lookups", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for cursor in 0..10_000u64 {
                acc ^= feistel_bounded.row_index_at(cursor).unwrap_or(0);
            }
            black_box(acc);
        });
    });

    group.bench_function("legacy_bounded_10k_lookups", |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for cursor in 0..10_000u64 {
                acc ^= legacy_bounded.row_at(cursor).unwrap_or(0);
            }
            black_box(acc);
        });
    });

    let feistel_epoch =
        FeistelSchedule::new(100_000, SamplingMode::Shuffle, None, None, 77).unwrap();

    group.bench_function("feistel_epoch_boundary_10k_lookups", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for cursor in 95_000..105_000u64 {
                acc ^= feistel_epoch.row_index_at(cursor).unwrap_or(0);
            }
            black_box(acc);
        });
    });

    group.bench_function("legacy_epoch_boundary_rebuild_and_10k_lookups", |b| {
        b.iter(|| {
            let epoch0 = legacy_epoch_shuffle(100_000, 77, 0);
            let epoch1 = legacy_epoch_shuffle(100_000, 77, 1);
            let mut acc = 0u32;
            for cursor in 95_000..105_000usize {
                let val = if cursor < 100_000 {
                    epoch0[cursor]
                } else {
                    epoch1[cursor - 100_000]
                };
                acc ^= val;
            }
            black_box(acc);
        });
    });

    group.finish();
}

criterion_group!(benches, bench_schedule_build, bench_schedule_dispatch);
criterion_main!(benches);
