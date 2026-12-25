#[cfg(test)]
mod test {

    use serial_test::serial;

    use crate::test_runner::test_base::TestBase;

    #[tokio::test]
    #[serial]
    async fn snapshot_basic_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/basic_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_key_filter_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/key_filter_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_multi_dbs_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/multi_dbs_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_cmds_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/cmds_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_hash_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/hash_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_list_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/list_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_set_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/set_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_stream_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/stream_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_string_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/string_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_zset_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/zset_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_length_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/length_test").await;
    }

    // test sinking rdb data by rewrite instead of restore
    #[tokio::test]
    #[serial]
    async fn snapshot_rewrite_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/rewrite_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_rewrite_stream_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/rewrite_stream_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_filter_db_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/filter_db_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_statistic_big_key_rdb_test() {
        TestBase::run_redis_statistic_test(
            "redis_to_redis/snapshot/7_0/statistic_big_key_rdb_test",
        )
        .await;
    }

    // TODO: fix this test
    // #[tokio::test]
    // #[serial]
    // async fn snapshot_statistic_big_key_test() {
    //     TestBase::run_redis_statistic_test("redis_to_redis/snapshot/7_0/statistic_big_key_test")
    //         .await;
    // }

    // #[tokio::test]
    // #[serial]
    // async fn snapshot_statistic_hot_key_test() {
    //     TestBase::run_redis_statistic_test("redis_to_redis/snapshot/7_0/statistic_hot_key_test")
    //         .await;
    // }

    #[tokio::test]
    #[serial]
    async fn snapshot_to_cluster_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/to_cluster_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_from_cluster_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/from_cluster_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_ttl_test() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/ttl_test").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_large_key() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/large_key").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_large_key_to_cluster() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/large_key_to_cluster").await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_large_key_from_cluster() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/large_key_from_cluster")
            .await;
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_large_key_restore() {
        TestBase::run_redis_snapshot_test("redis_to_redis/snapshot/7_0/large_key_restore").await;
    }
}
