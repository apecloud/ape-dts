EVAL "assert(redis.call('GET', KEYS[1]) == 'synced')" 1 ape_dts_heartbeat_key
EVAL "assert(redis.call('GET', KEYS[1]) == 'private:value' and redis.call('PTTL', KEYS[1]) > 0)" 1 user:{1}:a
EVAL "assert(redis.call('GET', KEYS[1]) == 'two' and redis.call('EXISTS', KEYS[2]) == 0 and redis.call('EXISTS', KEYS[3], KEYS[4]) == 2)" 4 user:{1}:renamed user:{1}:b private:{1}:a private:{1}:b
EVAL "assert(redis.call('HGET', KEYS[1], 'f') == 'private:value' and redis.call('EXISTS', KEYS[2], KEYS[3]) == 2)" 3 user:{2}:hash private:{2}:ignored private:{2}:last
EVAL "assert(redis.call('GET', KEYS[1]) == 'done' and #redis.call('XINFO', 'GROUPS', KEYS[2]) == 1)" 2 user:{2}:last user:{2}:stream
