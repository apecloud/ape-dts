use async_trait::async_trait;
use tokio::sync::Semaphore;

use crate::limiter::base_limiter::{Limiter, UnitType};

pub struct CapacityLimiter {
    semaphore: Semaphore,
    capacity: u32,
    unit_type: UnitType,
}

impl CapacityLimiter {
    pub fn new(capacity: usize, unit_type: UnitType) -> Self {
        Self {
            semaphore: Semaphore::new(capacity),
            capacity: u32::try_from(capacity).unwrap_or(u32::MAX),
            unit_type,
        }
    }
}

#[async_trait]
impl Limiter for CapacityLimiter {
    async fn acquire(&self, n: u32) -> anyhow::Result<()> {
        // An indivisible item larger than the buffer must wait for the entire
        // budget. Requesting more permits than exist would block forever.
        let permit = self.semaphore.acquire_many(n.min(self.capacity)).await?;
        permit.forget();
        Ok(())
    }

    async fn release(&self, n: u32) {
        self.semaphore.add_permits(n.min(self.capacity) as usize);
    }

    async fn get_unit_type(&self) -> UnitType {
        self.unit_type
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[tokio::test]
    async fn oversized_item_reserves_and_returns_exactly_the_byte_budget() {
        let limiter = CapacityLimiter::new(8, UnitType::Bytes);
        limiter.acquire(1).await.unwrap();
        assert!(limiter.acquire(12).now_or_never().is_none());
        limiter.release(1).await;

        limiter.acquire(12).now_or_never().unwrap().unwrap();
        assert!(limiter.acquire(1).now_or_never().is_none());
        limiter.release(12).await;
        assert_eq!(limiter.semaphore.available_permits(), 8);
    }
}
