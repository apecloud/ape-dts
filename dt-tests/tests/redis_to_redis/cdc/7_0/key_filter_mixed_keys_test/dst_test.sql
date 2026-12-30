EVAL "assert(redis.call('GET', KEYS[1]) == 'changed' and redis.call('GET', KEYS[2]) == 'changed' and redis.call('GET', KEYS[3]) == 'changed')" 3 user:1 private:1 ape_dts_heartbeat_key
EVAL "assert(redis.call('GET', KEYS[1]) == 'synced')" 1 user:after
SELECT 1
EVAL "assert(redis.call('DBSIZE') == 0)" 0
SELECT 0
