use std::{collections::VecDeque, future::Future, sync::Arc};

use anyhow::bail;
use async_mutex::Mutex;
use concurrent_queue::PopError;
use tokio::task::JoinSet;

use dt_common::{
    config::limiter_config::RateLimiterConfig,
    limiter::{
        base_limiter::{Limiter, UnitType},
        rate_limiter::RateLimiter,
    },
    log_debug,
    meta::{
        dcl_meta::dcl_data::DclData,
        ddl_meta::ddl_data::DdlData,
        dt_data::DtItem,
        dt_queue::{DtQueue, DtQueuePopError},
        row_data::RowData,
    },
    monitor::{
        counter::Counter, counter_type::CounterType, task_monitor_handle::TaskMonitorHandle,
    },
};
use dt_connector::Sinker;

type SharedSinker = Arc<Mutex<Box<dyn Sinker + Send>>>;

#[derive(Default)]
pub struct BaseParallelizer {
    pub popped_data: VecDeque<DtItem>,
    pub monitor: TaskMonitorHandle,
    sink_limiters: Vec<RateLimiter>,
    // If an item was deferred, earlier limiters already accepted it.
    next_sink_limiter: usize,
}

impl BaseParallelizer {
    pub fn new(monitor: TaskMonitorHandle, rate: Option<&RateLimiterConfig>) -> Self {
        Self {
            monitor,
            sink_limiters: rate.map(RateLimiter::from_config).unwrap_or_default(),
            ..Default::default()
        }
    }

    #[inline(always)]
    pub fn has_pending_data(&self) -> bool {
        !self.popped_data.is_empty()
    }

    #[inline(always)]
    pub fn has_sink_rate_limit(&self) -> bool {
        !self.sink_limiters.is_empty()
    }

    pub async fn drain(&mut self, buffer: &DtQueue) -> anyhow::Result<Vec<DtItem>> {
        let mut data = Vec::new();
        let mut record_size_counter = Counter::new(0, 0);
        let rate_limited = self.has_sink_rate_limit();
        // Bound the batch even when producers refill the queue while we drain.
        let available = buffer.len() + self.popped_data.len();

        // ddls and dmls should be drained separately
        for _ in 0..available {
            let Some(item) = self.pop(buffer, &mut record_size_counter).await? else {
                break;
            };
            if data.first().is_some_and(|first: &DtItem| {
                first.get_row_sql_type() != item.get_row_sql_type()
                    || first.data_origin_node != item.data_origin_node
            }) {
                self.popped_data.push_front(item);
                break;
            }
            if rate_limited && !self.acquire_sink_quota(&item, data.is_empty()).await? {
                log_debug!("sink rate limit reached, flushing {} items", data.len());
                self.popped_data.push_front(item);
                break;
            }
            data.push(item);
        }

        self.update_monitor(&record_size_counter).await;
        Ok(data)
    }

    async fn acquire_sink_quota(&mut self, item: &DtItem, wait: bool) -> anyhow::Result<bool> {
        while let Some(limiter) = self.sink_limiters.get(self.next_sink_limiter) {
            let amount = match limiter.unit_type() {
                UnitType::Records => 1,
                UnitType::Bytes => u32::try_from(item.get_data_size())?,
            };
            if wait {
                limiter.acquire(amount).await?;
            } else if !limiter.try_acquire(amount)? {
                return Ok(false);
            }
            self.next_sink_limiter += 1;
        }
        self.next_sink_limiter = 0;
        Ok(true)
    }

    pub async fn drain_by_count(
        &mut self,
        buffer: &DtQueue,
        max_count: usize,
    ) -> anyhow::Result<Vec<DtItem>> {
        let mut data = Vec::new();
        let mut record_size_counter = Counter::new(0, 0);
        let rate_limited = self.has_sink_rate_limit();
        while let Some(item) = self.pop(buffer, &mut record_size_counter).await? {
            if rate_limited {
                self.acquire_sink_quota(&item, true).await?;
            }
            data.push(item);
            if data.len() >= max_count {
                break;
            }
        }
        self.update_monitor(&record_size_counter).await;
        Ok(data)
    }

    pub async fn pop(
        &mut self,
        buffer: &DtQueue,
        record_size_counter: &mut Counter,
    ) -> anyhow::Result<Option<DtItem>> {
        if let Some(item) = self.popped_data.pop_front() {
            return Ok(Some(item));
        }
        match buffer.pop().await {
            Ok(item) => {
                record_size_counter.add(
                    item.dt_data.get_data_size(),
                    item.dt_data.get_data_count() as u64,
                );
                Ok(Some(item))
            }
            Err(DtQueuePopError::Queue(PopError::Empty)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn update_monitor(&self, record_size_counter: &Counter) {
        if record_size_counter.value > 0 {
            self.monitor
                .add_batch_counter(
                    self.monitor.default_task_id(),
                    CounterType::RecordSize,
                    record_size_counter.value,
                    record_size_counter.count,
                )
                .await;
        }
    }

    pub async fn sink_dml(
        &self,
        sub_data_items: Vec<Vec<RowData>>,
        sinkers: &[SharedSinker],
        parallel_size: usize,
        batch: bool,
    ) -> anyhow::Result<()> {
        let workers_used = self
            .sink_by_available_sinker(
                sub_data_items,
                sinkers,
                parallel_size,
                move |sinker, data| async move { sinker.lock().await.sink_dml(data, batch).await },
            )
            .await?;
        self.record_workers_per_drain(workers_used).await;
        Ok(())
    }

    pub async fn sink_ddl(
        &self,
        sub_data_items: Vec<Vec<DdlData>>,
        sinkers: &[SharedSinker],
        parallel_size: usize,
        batch: bool,
    ) -> anyhow::Result<()> {
        let workers_used = self
            .sink_by_available_sinker(
                sub_data_items,
                sinkers,
                parallel_size,
                move |sinker, data| async move { sinker.lock().await.sink_ddl(data, batch).await },
            )
            .await?;
        self.record_workers_per_drain(workers_used).await;
        Ok(())
    }

    pub async fn sink_dcl(
        &self,
        sub_data_items: Vec<Vec<DclData>>,
        sinkers: &[SharedSinker],
        parallel_size: usize,
        batch: bool,
    ) -> anyhow::Result<()> {
        let workers_used = self
            .sink_by_available_sinker(
                sub_data_items,
                sinkers,
                parallel_size,
                move |sinker, data| async move { sinker.lock().await.sink_dcl(data, batch).await },
            )
            .await?;
        self.record_workers_per_drain(workers_used).await;
        Ok(())
    }

    pub async fn sink_raw(
        &self,
        sub_data_items: Vec<Vec<DtItem>>,
        sinkers: &[SharedSinker],
        parallel_size: usize,
        batch: bool,
    ) -> anyhow::Result<()> {
        let workers_used = self
            .sink_by_available_sinker(
                sub_data_items,
                sinkers,
                parallel_size,
                move |sinker, data| async move { sinker.lock().await.sink_raw(data, batch).await },
            )
            .await?;
        self.record_workers_per_drain(workers_used).await;
        Ok(())
    }

    async fn sink_by_available_sinker<T, Run, Fut>(
        &self,
        sub_data_items: Vec<Vec<T>>,
        sinkers: &[SharedSinker],
        parallel_size: usize,
        run: Run,
    ) -> anyhow::Result<usize>
    where
        T: Send + 'static,
        Run: Fn(SharedSinker, Vec<T>) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        if sub_data_items.is_empty() {
            return Ok(0);
        }
        if parallel_size < 1 {
            bail!("parallel_size must be greater than 0");
        }
        if sinkers.is_empty() {
            bail!("sinkers must not be empty");
        }

        let mut pending = sub_data_items.into_iter();
        let active_sinkers = parallel_size.min(sinkers.len());
        let mut join_set = JoinSet::new();
        let spawn_sink_task = |join_set: &mut JoinSet<anyhow::Result<(usize, bool)>>,
                               sinker_index: usize,
                               worker_used: bool,
                               sinker: SharedSinker,
                               data: Vec<T>,
                               run: Run| {
            join_set.spawn(async move {
                run(sinker, data).await?;
                Ok((sinker_index, worker_used))
            });
        };

        for (sinker_index, sinker) in sinkers.iter().enumerate().take(active_sinkers) {
            let Some(data) = pending.next() else {
                break;
            };
            spawn_sink_task(
                &mut join_set,
                sinker_index,
                !data.is_empty(),
                sinker.clone(),
                data,
                run.clone(),
            );
        }

        let mut workers_used_count = 0;
        while let Some(result) = join_set.join_next().await {
            let (sinker_index, worker_used) = result??;
            if let Some(data) = pending.next() {
                let worker_used = worker_used || !data.is_empty();
                spawn_sink_task(
                    &mut join_set,
                    sinker_index,
                    worker_used,
                    sinkers[sinker_index].clone(),
                    data,
                    run.clone(),
                );
            } else if worker_used {
                workers_used_count += 1;
            }
        }

        Ok(workers_used_count)
    }

    pub async fn record_workers_per_drain(&self, workers_used_count: usize) {
        if workers_used_count == 0 {
            return;
        }
        self.monitor
            .add_batch_counter(
                self.monitor.default_task_id(),
                CounterType::SinkerWorkersPerDrain,
                workers_used_count as u64,
                1,
            )
            .await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_mutex::Mutex;

    use dt_common::{
        config::limiter_config::RateLimiterConfig,
        limiter::buffer_limiter::BufferLimiter,
        meta::{
            dt_data::{DtData, DtItem},
            dt_queue::DtQueue,
            position::Position,
            row_data::RowData,
            row_type::RowType,
        },
        monitor::counter::Counter,
    };
    use dt_connector::{sinker::dummy_sinker::DummySinker, Sinker};

    use super::BaseParallelizer;

    #[tokio::test]
    async fn pop_returns_none_when_queue_is_empty() {
        let mut parallelizer = BaseParallelizer::default();
        let queue = DtQueue::new(1, 0, None, None);
        let mut counter = Counter::new(0, 0);

        let item = parallelizer.pop(&queue, &mut counter).await.unwrap();

        assert!(item.is_none());
    }

    #[tokio::test]
    async fn drain_leaves_refills_for_the_next_batch() {
        let mut parallelizer = BaseParallelizer::default();
        let rate = RateLimiterConfig {
            max_rps: 1,
            max_mbps: 0,
        };
        let queue = DtQueue::new(2, 0, None, BufferLimiter::from_config(Some(&rate), None));
        let item = || DtItem {
            dt_data: DtData::Heartbeat {},
            position: Position::None,
            data_origin_node: String::new(),
        };
        queue.push(item()).await.unwrap();
        queue.push(item()).await.unwrap();

        // The second dequeue waits for its quota, letting the producer refill the queue.
        let (batch, push) = tokio::join!(biased; parallelizer.drain(&queue), queue.push(item()));
        push.unwrap();
        assert_eq!(batch.unwrap().len(), 2);
        assert_eq!(queue.len(), 1);
    }

    #[tokio::test]
    async fn rate_limited_item_is_retried_before_queue_items() {
        let rate = RateLimiterConfig {
            max_rps: 2,
            max_mbps: 1,
        };
        let mut parallelizer = BaseParallelizer::new(Default::default(), Some(&rate));
        let queue = DtQueue::new(2, 0, None, None);
        let row = |value, bytes| {
            let mut row_data =
                RowData::new("db".into(), "tb".into(), value, RowType::Insert, None, None);
            row_data.data_size = bytes;
            DtItem {
                dt_data: DtData::Dml { row_data },
                position: Position::None,
                data_origin_node: String::new(),
            }
        };
        queue.push(row(0, 1024 * 1024)).await.unwrap();
        queue.push(row(1, 1024 * 1024)).await.unwrap();

        let first = parallelizer.drain(&queue).await.unwrap();
        assert_eq!(first.len(), 1);
        assert!(queue.is_empty());
        assert!(parallelizer.has_pending_data());
        assert_eq!(parallelizer.next_sink_limiter, 1);

        queue.push(row(2, 0)).await.unwrap();
        let rest = parallelizer.drain(&queue).await.unwrap();
        assert_eq!(rest.len(), 2);
        for (index, item) in first.into_iter().chain(rest).enumerate() {
            assert!(
                matches!(item.dt_data, DtData::Dml { row_data } if row_data.chunk_id == index as u64)
            );
        }
        assert!(queue.is_empty());
        assert!(!parallelizer.has_pending_data());
        assert_eq!(parallelizer.next_sink_limiter, 0);
    }

    #[tokio::test]
    async fn sink_by_available_sinker_counts_distinct_workers_with_non_empty_data() {
        let parallelizer = BaseParallelizer::default();
        let sinkers = (0..3)
            .map(|_| {
                Arc::new(Mutex::new(
                    Box::new(DummySinker {}) as Box<dyn Sinker + Send>
                ))
            })
            .collect::<Vec<_>>();

        let workers_used = parallelizer
            .sink_by_available_sinker(
                vec![vec![1_u8], Vec::new(), vec![2_u8]],
                &sinkers,
                3,
                |_sinker, _data| async { Ok(()) },
            )
            .await
            .unwrap();

        assert_eq!(workers_used, 2);

        let reused_worker = parallelizer
            .sink_by_available_sinker(
                vec![Vec::new(), vec![1_u8]],
                &sinkers[..1],
                1,
                |_sinker, _data| async { Ok(()) },
            )
            .await
            .unwrap();

        assert_eq!(reused_worker, 1);
    }
}
