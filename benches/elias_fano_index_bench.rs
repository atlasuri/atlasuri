use atlasuri::engine::data_source::SamplingMode;
use atlasuri::engine::elias_fano::{
    EliasFanoSpanIndex, FLAG_HAS_HEADER, MappedIndexSidecar, parse_sha256_bytes,
};
use atlasuri::engine::feistel::FeistelSchedule;
use atlasuri::engine::mapped_data_source::{MappedDataSource, MappedFormat, RowSpan};
use hotpath::criterion::{Criterion, criterion_group, criterion_main};
use sha2::{Digest, Sha256};
use std::hint::black_box;
use std::io::Write as _;
use tempfile::NamedTempFile;

const ROW_COUNT: usize = 500_000;

fn create_500k_csv() -> (NamedTempFile, String, u64) {
    let mut f = NamedTempFile::new().expect("temp csv");
    let mut hasher = Sha256::new();
    let header = b"id,code\n";
    f.write_all(header).expect("write header");
    hasher.update(header);
    let mut total_bytes = header.len() as u64;

    let mut chunk = String::with_capacity(64 * 1024);
    for i in 0..ROW_COUNT {
        use std::fmt::Write as _;
        let _ = writeln!(chunk, "{i:08},key-{i:08}");
        if chunk.len() >= 60 * 1024 {
            f.write_all(chunk.as_bytes()).expect("write chunk");
            hasher.update(chunk.as_bytes());
            total_bytes += chunk.len() as u64;
            chunk.clear();
        }
    }
    if !chunk.is_empty() {
        f.write_all(chunk.as_bytes()).expect("write tail");
        hasher.update(chunk.as_bytes());
        total_bytes += chunk.len() as u64;
    }
    f.flush().expect("flush csv");
    (f, hex::encode(hasher.finalize()), total_bytes)
}

fn bench_elias_fano_vs_raw(c: &mut Criterion) {
    let (csv_file, sha_hex, byte_size) = create_500k_csv();
    let ds = MappedDataSource::open(csv_file.path(), "csv").expect("open 500k csv");
    let raw_spans: Vec<RowSpan> = ds.iter_spans(0, ds.row_count()).collect();
    let ef_index = EliasFanoSpanIndex::from_raw_spans(&raw_spans, true).expect("build EF");

    let sidecar = MappedIndexSidecar {
        mapped_format: MappedFormat::Csv,
        flags: FLAG_HAS_HEADER,
        dataset_sha256: parse_sha256_bytes(&sha_hex).expect("sha bytes"),
        dataset_byte_size: byte_size,
        header_row_offset: 0,
        headers: vec!["id".to_string(), "code".to_string()],
        index: ef_index.clone(),
    };
    let sidecar_bytes = sidecar.encode_bytes().expect("encode sidecar");

    let sched = FeistelSchedule::new(ROW_COUNT, SamplingMode::Shuffle, None, None, 42)
        .expect("feistel schedule");
    let feistel_indices: Vec<usize> = (0..10_000u64)
        .map(|cur| usize::try_from(sched.row_index_at(cur).expect("idx")).expect("usize"))
        .collect();

    let mut random_group = c.benchmark_group("ef_random_select_500k");
    random_group.bench_function("elias_fano_10k_feistel_select", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for &idx in &feistel_indices {
                let sp = ef_index.get(idx).expect("ef span");
                acc ^= sp.start ^ u64::from(sp.len);
            }
            black_box(acc);
        });
    });
    random_group.bench_function("raw_vec_10k_feistel_index", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for &idx in &feistel_indices {
                let sp = raw_spans[idx];
                acc ^= sp.start ^ u64::from(sp.len);
            }
            black_box(acc);
        });
    });
    random_group.finish();

    let mut slice_group = c.benchmark_group("ef_contiguous_slice_10k");
    slice_group.bench_function("elias_fano_iter_range_10k", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for sp in ef_index.iter_range(100_000, 10_000) {
                acc ^= sp.start ^ u64::from(sp.len);
            }
            black_box(acc);
        });
    });
    slice_group.bench_function("raw_vec_slice_10k", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for &sp in &raw_spans[100_000..110_000] {
                acc ^= sp.start ^ u64::from(sp.len);
            }
            black_box(acc);
        });
    });
    slice_group.finish();

    let mut open_group = c.benchmark_group("ef_cold_open_500k");
    open_group.bench_function("sidecar_decode_and_verify", |b| {
        b.iter(|| {
            black_box(
                MappedIndexSidecar::decode_and_verify(
                    black_box(&sidecar_bytes),
                    Some(&sha_hex),
                    byte_size,
                )
                .expect("verify sidecar"),
            )
        });
    });
    open_group.bench_function("full_csv_scan_open", |b| {
        b.iter(|| black_box(MappedDataSource::open(csv_file.path(), "csv").expect("full scan")));
    });
    open_group.finish();
}

criterion_group!(benches, bench_elias_fano_vs_raw);
criterion_main!(benches);
