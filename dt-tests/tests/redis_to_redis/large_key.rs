use dt_common::utils::redis_util::RedisUtil;
use rand::{rngs::StdRng, RngCore, SeedableRng};
use redis::{Commands, Connection};

use crate::test_runner::redis_test_runner::RedisTestRunner;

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
    runner.base.src_prepare_sqls.push("FLUSHALL".into());
    runner.base.dst_prepare_sqls.push("FLUSHALL".into());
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
    // Use incompressible bytes so the RDB value crosses 1 MiB in every encoding.
    let mut rng = StdRng::seed_from_u64(23);
    let mut values = vec![vec![0u8; 224 * 1024]; 5];
    for value in &mut values {
        rng.fill_bytes(value);
    }
    let keys = [list, hash, set, zset, string, stream, small];
    let target_version = RedisUtil::get_redis_version(dst)?;
    if target_version >= 3.0 {
        dst.rpush::<_, _, ()>(list, "stale element")?;
    }
    for (i, value) in values.iter().enumerate() {
        src.rpush::<_, _, ()>(list, value.as_slice())?;
        src.hset::<_, _, _, ()>(hash, i, value.as_slice())?;
        src.sadd::<_, _, ()>(set, value.as_slice())?;
        src.zadd::<_, _, _, ()>(zset, value.as_slice(), i as isize)?;
        if version >= 5.0 {
            redis::cmd("XADD")
                .arg(stream)
                .arg(format!("100-{}", i))
                .arg("field")
                .arg(value)
                .query::<()>(src)?;
        }
    }
    let string_value = values.concat();
    src.set::<_, _, ()>(string, string_value.as_slice())?;
    src.set::<_, _, ()>(small, "ordinary restore")?;
    src.pexpire::<_, ()>(list, 600_000)?;
    let before = eval_calls(dst)?;
    runner.base.start_task().await?;
    let (src, dst) = runner.connections_for_key(list);
    // Each five-element collection needs three data batches and one publish.
    let expected = 4 * 4 + 2 + if version >= 5.0 { 4 } else { 0 };
    assert_eq!(eval_calls(dst)? - before, expected);
    let actual: Vec<Vec<u8>> = dst.lrange(list, 0, -1)?;
    assert!(actual == values);
    let actual: Vec<u8> = dst.get(string)?;
    assert!(actual == string_value);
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
    src.del::<_, ()>(&keys[..])?;
    dst.del::<_, ()>(&keys[..])?;
    Ok(())
}
