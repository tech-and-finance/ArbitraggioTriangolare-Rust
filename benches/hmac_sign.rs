//! Benchmark HMAC-SHA256 signing throughput (Module 8 hot path).
//! Run: `cargo bench --bench hmac_sign`

#[path = "../src/error.rs"]
mod error;
#[path = "../src/signing.rs"]
mod signing;

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use signing::BinanceSigner;

fn bench_sign(c: &mut Criterion) {
    let signer = BinanceSigner::new("test-secret-32-chars-fake-key-bench").unwrap();
    let typical_query = b"symbol=BTCUSDT&side=BUY&type=MARKET&quoteOrderQty=22&newClientOrderId=arb-1715180400123456789-l1&recvWindow=5000&timestamp=1715180400000";

    c.bench_function("sign_to_stack typical Binance order query", |b| {
        b.iter(|| {
            let buf = signer.sign_to_stack(black_box(typical_query));
            black_box(buf);
        })
    });

    c.bench_function("sign String alloc (legacy api)", |b| {
        b.iter(|| {
            let s = signer.sign(black_box(typical_query));
            black_box(s);
        })
    });
}

criterion_group!(benches, bench_sign);
criterion_main!(benches);
