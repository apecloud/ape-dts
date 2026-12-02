use std::num::NonZeroU32;

use async_trait::async_trait;
use governor::{DefaultDirectRateLimiter, Quota};

use crate::{
    config::limiter_config::RateLimiterConfig,
    error::DtError,
    limiter::base_limiter::{Limiter, UnitType},
    log_error, log_warn,
};

pub struct RateLimiter {
    limiter: DefaultDirectRateLimiter,
    capacity: u32,
    unit_type: UnitType,
}

impl RateLimiter {
    pub fn from_config(config: &RateLimiterConfig) -> Vec<Self> {
        let mut limiters = Vec::new();
        if config.max_rps > 0 {
            limiters.push(Self::new(config.max_rps, UnitType::Records));
        }
        match config.max_mbps.checked_mul(1024 * 1024) {
            Some(0) => {}
            Some(bps) => limiters.push(Self::new(bps, UnitType::Bytes)),
            None => log_error!(
                "max_mbps={} is too large and will be ignored to prevent overflow",
                config.max_mbps
            ),
        }
        limiters
    }

    pub fn new(mut rate: u32, unit_type: UnitType) -> Self {
        if rate == 0 {
            rate = u32::MAX;
            log_error!(
                "Rate limiter is set to 0, which means no limit. Using max u32 value as the rate."
            );
        }
        let rate = NonZeroU32::new(rate).unwrap_or(NonZeroU32::MAX);
        let quota = Quota::per_second(rate);
        let limiter = governor::RateLimiter::direct(quota);
        Self {
            limiter,
            capacity: rate.get(),
            unit_type,
        }
    }

    pub fn unit_type(&self) -> UnitType {
        self.unit_type
    }

    pub fn try_acquire(&self, n: u32) -> anyhow::Result<bool> {
        let Some(n) = NonZeroU32::new(n) else {
            return Ok(true);
        };
        if n.get() == 1 {
            return Ok(self.limiter.check().is_ok());
        }
        let result = self.limiter.check_n(n).map_err(|err| {
            anyhow::anyhow!(
                "`{}` exceeds max capacity `{}` of the rate limiter: {}",
                n,
                self.capacity,
                err
            )
        })?;
        Ok(result.is_ok())
    }
}

#[async_trait]
impl Limiter for RateLimiter {
    async fn acquire(&self, n: u32) -> anyhow::Result<()> {
        let num = if let Some(num) = NonZeroU32::new(n) {
            num
        } else {
            log_warn!("Trying to acquire 0 from rate limiter, which means no acquire. Ignoring.");
            return Ok(());
        };
        match self.limiter.until_n_ready(num).await {
            Ok(_) => {}
            Err(e) => {
                let error_msg = format!(
                    "`{}` exceeds max capacity `{}` of the rate limiter: {}",
                    n, self.capacity, e
                );
                log_error!("{}", error_msg);
                return Err(DtError::InvalidConfig(error_msg).into());
            }
        }
        Ok(())
    }

    async fn release(&self, _n: u32) {}

    async fn get_unit_type(&self) -> UnitType {
        self.unit_type
    }
}
