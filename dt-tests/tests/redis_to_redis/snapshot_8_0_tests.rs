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
}

#[tokio::test]
#[serial_test::serial]
async fn snapshot_large_key() {
    crate::redis_to_redis::large_key::run("redis_to_redis/snapshot/8_0/large_key")
        .await
        .unwrap();
}
