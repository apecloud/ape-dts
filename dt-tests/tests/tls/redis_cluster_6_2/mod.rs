use crate::test_runner::test_base::TestBase;

tls_task_tests!(require, "redis_cluster_6_2", Require; snapshot_and_cdc => "snapshot_and_cdc");

#[tokio::test]
#[serial_test::serial]
async fn snapshot_large_key() {
    TestBase::run_redis_snapshot_test("tls/redis_cluster_6_2/large_key").await;
}
