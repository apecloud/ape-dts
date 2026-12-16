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

    // A single indivisible item may exceed the budget, but must hold it exclusively.
    fn permits(&self, n: u32) -> u32 {
        n.min(self.capacity)
    }
}

#[async_trait]
impl Limiter for CapacityLimiter {
    async fn acquire(&self, n: u32) -> anyhow::Result<()> {
        self.semaphore.acquire_many(self.permits(n)).await?.forget();
        Ok(())
    }

    fn release(&self, n: u32) {
        self.semaphore.add_permits(self.permits(n) as usize);
    }

    fn unit_type(&self) -> UnitType {
        self.unit_type
    }
}
