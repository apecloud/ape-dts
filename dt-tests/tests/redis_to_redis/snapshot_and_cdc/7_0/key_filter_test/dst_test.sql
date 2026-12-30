EVAL "assert(redis.call('DBSIZE') == 5 and redis.call('EXISTS', unpack(KEYS)) == 5)" 5 user:list counter item:1 item:2 user:created
EVAL "assert(redis.call('LRANGE', KEYS[1], 0, -1)[3] == 'c' and redis.call('PTTL', KEYS[1]) > 0)" 1 user:list
EVAL "assert(redis.call('GET', KEYS[1]) == '11' and redis.call('GET', KEYS[2]) == 'new')" 2 counter item:1
EVAL "assert(redis.call('GET', KEYS[1]) == 'second' and redis.call('GET', KEYS[2]) == 'ok' and redis.call('EXISTS', KEYS[3]) == 0)" 3 item:2 user:created user:tmp:list
SELECT 1
EVAL "assert(redis.call('DBSIZE') == 0)" 0
SELECT 0
