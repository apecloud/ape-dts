tls_task_tests!(require, "redis_cluster_6_2", Require; snapshot_and_cdc => "snapshot_and_cdc");

#[tokio::test]
#[serial_test::serial]
async fn snapshot_large_key() {
    crate::redis_to_redis::large_key::run("tls/redis_cluster_6_2/large_key")
        .await
        .unwrap();
}
