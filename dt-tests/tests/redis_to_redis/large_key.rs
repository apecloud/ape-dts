use dt_common::utils::redis_util::RedisUtil;
use redis::{Commands, Connection};

use crate::{
    test_config_util::TestConfigUtil,
    test_runner::{
        base_test_runner::{BaseTestRunner, SqlLoadStrategy},
        redis_test_runner::RedisTestRunner,
    },
};

fn load_fixture(file: &str) -> Vec<String> {
    let path =
        TestConfigUtil::get_absolute_path(&format!("redis_to_redis/snapshot/large_key/{file}"));
    let commands = BaseTestRunner::load_sql_file(&path, SqlLoadStrategy::Line);
    assert!(!commands.is_empty(), "missing or empty fixture: {path}");
    commands
}

fn eval_calls(conn: &mut Connection) -> anyhow::Result<u64> {
    let stats: String = redis::cmd("INFO").arg("commandstats").query(conn)?;
    for line in stats.lines() {
        if let Some(fields) = line.strip_prefix("cmdstat_eval:calls=") {
            return Ok(fields.split(',').next().unwrap().parse()?);
        }
    }
    Ok(0)
}

pub async fn run(dir: &str) -> anyhow::Result<()> {
    let mut runner = RedisTestRunner::new_default(dir).await?;
    runner.base.src_prepare_sqls = load_fixture("prepare.sql");
    runner.base.dst_prepare_sqls = runner.base.src_prepare_sqls.clone();
    runner.execute_prepare_sqls()?;
    // All keys share a slot, including when the target is a cluster.
    let list = "{large-key}:list";
    let hash = "{large-key}:hash";
    let set = "{large-key}:set";
    let zset = "{large-key}:zset";
    let string = "{large-key}:string";
    let stream = "{large-key}:stream";
    let small = "{large-key}:small";
    let (src, dst) = runner.connections_for_key(list);
    let version = RedisUtil::get_redis_version(src)?;
    let target_version = RedisUtil::get_redis_version(dst)?;
    runner.base.src_test_sqls = load_fixture("src_test.sql");
    if version >= 5.0 {
        runner
            .base
            .src_test_sqls
            .extend(load_fixture("src_stream.sql"));
    }
    runner.execute_test_sqls()?;
    if target_version >= 3.0 {
        runner.base.dst_test_sqls = load_fixture("dst_test.sql");
        runner.execute_target_test_sqls();
    }
    let (src, dst) = runner.connections_for_key(list);
    let values: Vec<Vec<u8>> = src.lrange(list, 0, -1)?;
    assert_eq!(values.len(), 5);
    assert!(values.iter().all(|v| v.len() == 224 * 1024));
    let before = eval_calls(dst)?;
    runner.base.start_task().await?;
    let (src, dst) = runner.connections_for_key(list);
    // Each five-element collection needs three data batches and one publish.
    let expected = 4 * 4 + 2 + if version >= 5.0 { 4 } else { 0 };
    assert_eq!(eval_calls(dst)? - before, expected);
    let actual: Vec<Vec<u8>> = dst.lrange(list, 0, -1)?;
    assert!(actual == values);
    let actual: Vec<u8> = dst.get(string)?;
    assert!(actual == values.concat());
    assert_eq!(dst.get::<_, String>(small)?, "ordinary restore");
    for (i, value) in values.iter().enumerate() {
        assert!(dst.hget::<_, _, Vec<u8>>(hash, i)? == *value);
        assert!(dst.sismember::<_, _, bool>(set, value.as_slice())?);
        assert_eq!(dst.zscore::<_, _, f64>(zset, value.as_slice())?, i as f64);
    }
    if version >= 5.0 {
        let entries = |conn: &mut Connection| {
            redis::cmd("XRANGE")
                .arg(stream)
                .arg("-")
                .arg("+")
                .query::<redis::Value>(conn)
        };
        assert!(entries(src)? == entries(dst)?);
    }
    let ttl: i64 = dst.pttl(list)?;
    assert!(ttl > 0 && ttl.abs_diff(src.pttl::<_, i64>(list)?) < 500);
    let keys = [list, hash, set, zset, string, stream, small];
    src.del::<_, ()>(&keys[..])?;
    dst.del::<_, ()>(&keys[..])?;
    Ok(())
}
