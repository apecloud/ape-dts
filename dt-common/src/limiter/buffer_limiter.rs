use crate::{
    config::limiter_config::{CapacityLimiterConfig, RateLimiterConfig},
    limiter::base_limiter::{Limiter, UnitType},
    limiter::rate_limiter::RateLimiter,
    log_error,
    meta::dt_data::DtItem,
};

pub struct BufferLimiter {
    limiters: Vec<Box<dyn Limiter + Send + Sync>>,
}

impl BufferLimiter {
    pub fn from_config(
        rate_limiter_config: Option<&RateLimiterConfig>,
        capacity_limiter_config: Option<&CapacityLimiterConfig>,
    ) -> Option<Self> {
        let mut limiters: Vec<Box<dyn Limiter + Send + Sync>> = Vec::new();

        if let Some(rate_cfg) = rate_limiter_config {
            for limiter in RateLimiter::from_config(rate_cfg) {
                limiters.push(Box::new(limiter));
            }
        }

        if let Some(cap_cfg) = capacity_limiter_config {
            if cap_cfg.buffer_size > 0 {
                limiters.push(Box::new(
                    crate::limiter::capacity_limiter::CapacityLimiter::new(
                        cap_cfg.buffer_size,
                        UnitType::Records,
                    ),
                ));
            }

            if cap_cfg.buffer_memory_mb > 0
                && cap_cfg.buffer_memory_mb as u64 <= (u32::MAX / (1024 * 1024)) as u64
            {
                let capacity_bytes = cap_cfg.buffer_memory_mb * 1024 * 1024;
                limiters.push(Box::new(
                    crate::limiter::capacity_limiter::CapacityLimiter::new(
                        capacity_bytes,
                        UnitType::Bytes,
                    ),
                ));
            } else if cap_cfg.buffer_memory_mb > 0 {
                log_error!(
                    "buffer_memory_mb={} is too large and will be ignored to prevent overflow",
                    cap_cfg.buffer_memory_mb
                );
            }
        }

        if limiters.is_empty() {
            None
        } else {
            Some(Self { limiters })
        }
    }

    pub async fn acquire(&self, dt_item: &DtItem) -> anyhow::Result<()> {
        for limiter in &self.limiters {
            match limiter.get_unit_type().await {
                UnitType::Bytes => {
                    let size = u32::try_from(dt_item.get_data_size()).unwrap_or(u32::MAX);
                    limiter.acquire(size).await?;
                }
                UnitType::Records => {
                    limiter.acquire(1).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn release(&self, dt_item: &DtItem) {
        for limiter in &self.limiters {
            match limiter.get_unit_type().await {
                UnitType::Bytes => {
                    let size = u32::try_from(dt_item.get_data_size()).unwrap_or(u32::MAX);
                    limiter.release(size).await;
                }
                UnitType::Records => {
                    limiter.release(1).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::{Duration, Instant},
    };

    #[cfg(target_pointer_width = "64")]
    use futures::FutureExt;
    use tokio::sync::Barrier;

    use super::BufferLimiter;
    use crate::{
        config::limiter_config::{CapacityLimiterConfig, RateLimiterConfig},
        meta::{
            col_value::ColValue,
            dt_data::{DtData, DtItem},
            position::Position,
            row_data::RowData,
            row_type::RowType,
        },
    };

    // ── helpers ──────────────────────────────────────────────────────────────

    fn build_configs(
        max_rps: u32,
        max_mbps: u32,
        buffer_size: usize,
        buffer_memory_mb: usize,
    ) -> (RateLimiterConfig, CapacityLimiterConfig) {
        (
            RateLimiterConfig { max_rps, max_mbps },
            CapacityLimiterConfig {
                buffer_size,
                buffer_memory_mb,
            },
        )
    }

    /// A record item: `get_data_size()` == 0 → only record-unit limiters apply.
    /// Do NOT combine with an active `max_bps` limiter (would panic on `acquire(0)`).
    fn record_item() -> DtItem {
        DtItem {
            dt_data: DtData::Begin {},
            position: Position::None,
            data_origin_node: "test".to_string(),
        }
    }

    /// A bytes item: `get_data_size()` == `data_size` → both record and byte
    /// limiters apply.
    fn bytes_item(data_size: usize) -> DtItem {
        DtItem {
            dt_data: DtData::Dml {
                row_data: RowData {
                    db: String::new(),
                    schema: "db".to_string(),
                    tb: "tb".to_string(),
                    chunk_id: 0,
                    row_type: RowType::Insert,
                    before: None,
                    after: Some(HashMap::from([(
                        "c1".to_string(),
                        ColValue::RawString(b"ij".to_vec()),
                    )])),
                    data_size,
                    is_not_origin: false,
                },
            },
            position: Position::None,
            data_origin_node: "test".to_string(),
        }
    }

    /// Atomically update a peak counter with a CAS loop.
    fn update_peak(peak: &AtomicUsize, current: usize) {
        loop {
            let prev = peak.load(Ordering::SeqCst);
            if current <= prev {
                break;
            }
            if peak
                .compare_exchange(prev, current, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
    }

    // ── parameter 1: max_rps (rate limiter – records/s) ──────────────────────
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_rps_throttles_record_throughput_multithread() {
        const RPS: u32 = 5;
        const TASKS: usize = 10;

        let (rate_cfg, cap_cfg) = build_configs(RPS, 0, 0, 0);
        let limiter =
            Arc::new(BufferLimiter::from_config(Some(&rate_cfg), Some(&cap_cfg)).unwrap());
        let item = Arc::new(record_item());
        let barrier = Arc::new(Barrier::new(TASKS));

        let start = Instant::now();
        let handles: Vec<_> = (0..TASKS)
            .map(|_| {
                let limiter = limiter.clone();
                let item = item.clone();
                let barrier = barrier.clone();
                tokio::spawn(async move {
                    barrier.wait().await; // all tasks race together
                    limiter.acquire(&item).await.unwrap();
                    limiter.release(&item).await;
                })
            })
            .collect();

        for h in handles {
            h.await.unwrap();
        }

        assert!(
            start.elapsed() >= Duration::from_millis(900),
            "max_rps={RPS} did not throttle: finished in {:?}",
            start.elapsed()
        );
    }

    // ── parameter 2: max_mbps (rate limiter – MB/s) ─────────────────────────
    //
    // With max_mbps=1 the byte quota is 1×1024×1024 = 1_048_576 tokens/s.
    // Each item is exactly 1 MB (1_048_576 bytes), so the first task drains the
    // full bucket immediately; the second task must wait ≈ 1 s for refill.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_mbps_throttles_byte_throughput_multithread() {
        const MBPS: u32 = 1; // 1 MB/s
        const ITEM_BYTES: usize = 1024 * 1024; // exactly 1 MB per item
        const TASKS: usize = 2; // task 1 passes instantly; task 2 waits ~1 s

        let (rate_cfg, cap_cfg) = build_configs(0, MBPS, 0, 0);
        let limiter =
            Arc::new(BufferLimiter::from_config(Some(&rate_cfg), Some(&cap_cfg)).unwrap());
        let item = Arc::new(bytes_item(ITEM_BYTES));
        let barrier = Arc::new(Barrier::new(TASKS));

        let start = Instant::now();
        let handles: Vec<_> = (0..TASKS)
            .map(|_| {
                let limiter = limiter.clone();
                let item = item.clone();
                let barrier = barrier.clone();
                tokio::spawn(async move {
                    barrier.wait().await;
                    limiter.acquire(&item).await.unwrap();
                    limiter.release(&item).await;
                })
            })
            .collect();

        for h in handles {
            h.await.unwrap();
        }

        // 2 × 1 MB at 1 MB/s ≈ 2 s; assert ≥ 900 ms to tolerate timer jitter
        assert!(
            start.elapsed() >= Duration::from_millis(900),
            "max_mbps={MBPS} did not throttle: finished in {:?}",
            start.elapsed()
        );
    }

    // ── parameter 3: buffer_size (capacity limiter – records) ────────────────
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn buffer_size_caps_concurrent_records_multithread() {
        const CAPACITY: usize = 2;
        const TASKS: usize = 6;

        let (rate_cfg, cap_cfg) = build_configs(0, 0, CAPACITY, 0);
        let limiter =
            Arc::new(BufferLimiter::from_config(Some(&rate_cfg), Some(&cap_cfg)).unwrap());
        let item = Arc::new(record_item());
        let barrier = Arc::new(Barrier::new(TASKS));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));

        let handles: Vec<_> = (0..TASKS)
            .map(|_| {
                let limiter = limiter.clone();
                let item = item.clone();
                let barrier = barrier.clone();
                let in_flight = in_flight.clone();
                let max_in_flight = max_in_flight.clone();

                tokio::spawn(async move {
                    barrier.wait().await;
                    limiter.acquire(&item).await.unwrap();

                    let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    update_peak(&max_in_flight, current);

                    tokio::time::sleep(Duration::from_millis(50)).await;

                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    limiter.release(&item).await;
                })
            })
            .collect();

        for h in handles {
            h.await.unwrap();
        }

        let peak = max_in_flight.load(Ordering::SeqCst);
        assert!(
            peak <= CAPACITY,
            "buffer_size={CAPACITY} violated: {peak} tasks in flight simultaneously"
        );
        assert!(peak >= 1, "no task was ever observed in-flight");
    }

    // ── parameter 4: buffer_memory_mb (capacity limiter – bytes) ─────────────
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn buffer_memory_mb_caps_concurrent_bytes_multithread() {
        const MEM_MB: usize = 1;
        const ITEM_BYTES: usize = 400_000; // floor(1_048_576 / 400_000) == 2
        const CAPACITY: usize = 1_048_576 / ITEM_BYTES; // == 2
        const TASKS: usize = 6;

        let (rate_cfg, cap_cfg) = build_configs(0, 0, 0, MEM_MB);
        let limiter =
            Arc::new(BufferLimiter::from_config(Some(&rate_cfg), Some(&cap_cfg)).unwrap());
        let item = Arc::new(bytes_item(ITEM_BYTES));
        let barrier = Arc::new(Barrier::new(TASKS));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));

        let handles: Vec<_> = (0..TASKS)
            .map(|_| {
                let limiter = limiter.clone();
                let item = item.clone();
                let barrier = barrier.clone();
                let in_flight = in_flight.clone();
                let max_in_flight = max_in_flight.clone();

                tokio::spawn(async move {
                    barrier.wait().await;
                    limiter.acquire(&item).await.unwrap();

                    let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    update_peak(&max_in_flight, current);

                    tokio::time::sleep(Duration::from_millis(50)).await;

                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    limiter.release(&item).await;
                })
            })
            .collect();

        for h in handles {
            h.await.unwrap();
        }

        let peak = max_in_flight.load(Ordering::SeqCst);
        assert!(
            peak <= CAPACITY,
            "buffer_memory_mb={MEM_MB} (max {CAPACITY} items) violated: {peak} items in flight"
        );
        assert!(peak >= 1, "no task was ever observed in-flight");
    }

    // ── all four parameters combined ─────────────────────────────────────────
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn all_four_params_enforce_capacity_concurrently_multithread() {
        const ITEM_BYTES: usize = 100;
        const BUF_SIZE: usize = 2;
        const TASKS: usize = 6;

        // max_rps=10_000 → non-binding for 6 record-sized tasks
        // max_mbps=10    → 10 MB/s; 6 × 100 B = 600 B << 10 MB, non-binding
        // buffer_size=2  → binding capacity constraint
        // buffer_memory_mb=1 → 1 MB / 100 B = 10_485 slots, non-binding
        let (rate_cfg, cap_cfg) = build_configs(10_000, 10, BUF_SIZE, 1);
        let limiter =
            Arc::new(BufferLimiter::from_config(Some(&rate_cfg), Some(&cap_cfg)).unwrap());
        let item = Arc::new(bytes_item(ITEM_BYTES));
        let barrier = Arc::new(Barrier::new(TASKS));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));

        let handles: Vec<_> = (0..TASKS)
            .map(|_| {
                let limiter = limiter.clone();
                let item = item.clone();
                let barrier = barrier.clone();
                let in_flight = in_flight.clone();
                let max_in_flight = max_in_flight.clone();
                let completed = completed.clone();

                tokio::spawn(async move {
                    barrier.wait().await;
                    limiter.acquire(&item).await.unwrap();

                    let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    update_peak(&max_in_flight, current);

                    tokio::time::sleep(Duration::from_millis(30)).await;

                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    limiter.release(&item).await;
                    completed.fetch_add(1, Ordering::SeqCst);
                })
            })
            .collect();

        for h in handles {
            h.await.unwrap();
        }

        let peak = max_in_flight.load(Ordering::SeqCst);
        assert!(
            peak <= BUF_SIZE,
            "buffer_size={BUF_SIZE} violated: {peak} tasks in flight simultaneously"
        );
        assert_eq!(
            completed.load(Ordering::SeqCst),
            TASKS,
            "not all {TASKS} tasks completed"
        );
    }

    // ── acquire / release permit symmetry ────────────────────────────────────
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn capacity_permits_fully_restored_after_release() {
        const CAPACITY: usize = 3;

        let (rate_cfg, cap_cfg) = build_configs(0, 0, CAPACITY, 0);
        let limiter =
            Arc::new(BufferLimiter::from_config(Some(&rate_cfg), Some(&cap_cfg)).unwrap());
        let item = Arc::new(record_item());

        // Exhaust and return all permits sequentially.
        for _ in 0..CAPACITY {
            limiter.acquire(&item).await.unwrap();
            limiter.release(&item).await;
        }

        // Now all CAPACITY tasks should acquire without blocking.
        let barrier = Arc::new(Barrier::new(CAPACITY));
        let start = Instant::now();

        let handles: Vec<_> = (0..CAPACITY)
            .map(|_| {
                let limiter = limiter.clone();
                let item = item.clone();
                let barrier = barrier.clone();
                tokio::spawn(async move {
                    barrier.wait().await;
                    limiter.acquire(&item).await.unwrap();
                    limiter.release(&item).await;
                })
            })
            .collect();

        for h in handles {
            h.await.unwrap();
        }

        assert!(
            start.elapsed() < Duration::from_millis(500),
            "permits not restored after release: second round took {:?}",
            start.elapsed()
        );
    }

    // ── memory capacity: byte-level blocking ─────────────────────────────────
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn buffer_memory_mb_blocks_when_bytes_exhausted() {
        // 1 MB = 1_048_576 bytes; one item = 800_000 bytes.
        // After first item: 248_576 bytes remain → second item blocks.
        const MEM_MB: usize = 1;
        const ITEM_BYTES: usize = 800_000;

        let (rate_cfg, cap_cfg) = build_configs(0, 0, 0, MEM_MB);
        let limiter =
            Arc::new(BufferLimiter::from_config(Some(&rate_cfg), Some(&cap_cfg)).unwrap());
        let item = Arc::new(bytes_item(ITEM_BYTES));

        // First slot – should succeed immediately.
        limiter.acquire(&item).await.unwrap();

        // Second slot – will block until the first is released.
        let limiter2 = limiter.clone();
        let item2 = item.clone();
        let second_acquired = Arc::new(AtomicUsize::new(0));
        let second_acquired2 = second_acquired.clone();

        let handle = tokio::spawn(async move {
            limiter2.acquire(&item2).await.unwrap();
            second_acquired2.store(1, Ordering::SeqCst);
            limiter2.release(&item2).await;
        });

        // Give the spawned task time to reach acquire and block.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            second_acquired.load(Ordering::SeqCst),
            0,
            "second item should still be blocked"
        );

        // Unblock: release the first item.
        limiter.release(&item).await;
        handle.await.unwrap();

        assert_eq!(
            second_acquired.load(Ordering::SeqCst),
            1,
            "second item should have completed after release"
        );
    }

    #[cfg(target_pointer_width = "64")]
    #[tokio::test]
    async fn large_item_size_does_not_wrap_to_zero() {
        let (_, capacity) = build_configs(0, 0, 0, 1);
        let limiter = BufferLimiter::from_config(None, Some(&capacity)).unwrap();
        let item = bytes_item(u32::MAX as usize + 1);
        limiter.acquire(&item).now_or_never().unwrap().unwrap();
        assert!(limiter.acquire(&bytes_item(1)).now_or_never().is_none());
        limiter.release(&item).await;
        limiter
            .acquire(&bytes_item(1))
            .now_or_never()
            .unwrap()
            .unwrap();
    }
}
