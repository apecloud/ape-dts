use async_trait::async_trait;

#[derive(Clone, Copy)]
pub enum UnitType {
    Bytes,
    Records,
}

#[async_trait]
pub trait Limiter {
    async fn acquire(&self, n: u32) -> anyhow::Result<()>;
    fn release(&self, n: u32);
    fn unit_type(&self) -> UnitType;
}
