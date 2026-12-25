#[cfg(test)]
mod test {
    use serial_test::serial;

    use crate::test_runner::{
        redis_cycle_test_runner::RedisCycleTestRunner, redis_test_runner::RedisTestRunner,
        test_base::TestBase,
    };

    #[tokio::test]
    #[serial]
    async fn cdc_basic_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/cdc/7_0/basic_test", 2000, 3000).await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_multi_dbs_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/cdc/7_0/multi_dbs_test", 2000, 3000).await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_multi_exec_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/cdc/7_0/multi_exec_test", 2000, 3000).await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_cmds_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/cdc/7_0/cmds_test", 2000, 5000).await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_filter_db_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/cdc/7_0/filter_db_test", 2000, 3000).await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_key_filter_to_cluster_test() {
        TestBase::run_redis_cdc_test(
            "redis_to_redis/cdc/7_0/key_filter_to_cluster_test",
            2000,
            3000,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_key_filter_mixed_keys_test() {
        RedisTestRunner::new_default("redis_to_redis/cdc/7_0/key_filter_mixed_keys_test")
            .await
            .unwrap()
            .run_cdc_error_test("MSET contains both included and excluded keys")
            .await
            .unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn cdc_key_filter_flushdb_test() {
        RedisTestRunner::new_default("redis_to_redis/cdc/7_0/key_filter_flushdb_test")
            .await
            .unwrap()
            .run_cdc_error_test("FLUSHDB has no keys for [source.key]")
            .await
            .unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn cdc_to_cluster_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/cdc/7_0/to_cluster_test", 2000, 3000).await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_from_cluster_test() {
        TestBase::run_redis_cdc_test("redis_to_redis/cdc/7_0/from_cluster_test", 2000, 3000).await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_heartbeat_test() {
        TestBase::run_redis_heartbeat_test("redis_to_redis/cdc/7_0/heartbeat_test", 2000, 2000)
            .await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_cycle_basic_test() {
        RedisCycleTestRunner::run_cycle_cdc_test(
            "redis_to_redis/cdc/7_0/cycle_basic_test",
            1000,
            2000,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_cycle_net_test() {
        RedisCycleTestRunner::run_cycle_cdc_test(
            "redis_to_redis/cdc/7_0/cycle_net_test",
            1000,
            2000,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn cdc_cycle_star_test() {
        RedisCycleTestRunner::run_cycle_cdc_test(
            "redis_to_redis/cdc/7_0/cycle_star_test",
            1000,
            2000,
        )
        .await;
    }
}
