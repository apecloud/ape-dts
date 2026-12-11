tls_task_tests!(verify_ca, "redis_7_0", VerifyCa; snapshot_and_cdc => "snapshot_and_cdc");
tls_task_tests!(verify_full, "redis_7_0", VerifyFull; snapshot_and_cdc => "snapshot_and_cdc");

#[tokio::test]
#[serial_test::serial]
async fn snapshot_large_key() {
    crate::redis_to_redis::large_key::run("tls/redis_7_0/large_key")
        .await
        .unwrap();
}
