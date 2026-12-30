#[cfg(test)]
mod test {
    use serial_test::serial;

    use crate::test_runner::test_base::TestBase;

    #[tokio::test]
    #[serial]
    async fn snapshot_and_cdc_basic_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/snapshot_and_cdc/7_0/basic_test", 2000, 3000)
            .await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_and_cdc_repl_stream_db_test() {
        TestBase::run_redis_cdc_test(
            "redis_to_redis/snapshot_and_cdc/7_0/repl_stream_db_test",
            2000,
            3000,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_and_cdc_db_map_test() {
        TestBase::run_redis_cdc_test(
            "redis_to_redis/snapshot_and_cdc/7_0/db_map_test",
            2000,
            3000,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_and_cdc_rewrite_test() {
        TestBase::run_redis_cdc_test(
            "redis_to_redis/snapshot_and_cdc/7_0/rewrite_test",
            2000,
            3000,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_and_cdc_key_filter_test() {
        TestBase::run_redis_cdc_test(
            "redis_to_redis/snapshot_and_cdc/7_0/key_filter_test",
            2000,
            3000,
        )
        .await;
    }
}
