#[cfg(test)]
mod test {
    use serial_test::serial;

    use crate::test_runner::test_base::TestBase;

    #[tokio::test]
    #[serial]
    async fn snapshot_cmds_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/8_0/cmds_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_json_test() {
        TestBase::run_redis_rejson_snapshot_test("redis_to_redis/snapshot/8_0/json_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_large_key() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/8_0/large_key").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_rewrite_hash_expiry() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/8_0/rewrite_hash_expiry").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_rewrite_fallback() {
        TestBase::run_redis_rejson_snapshot_test("redis_to_redis/snapshot/8_0/rewrite_fallback")
            .await;
    }
}
