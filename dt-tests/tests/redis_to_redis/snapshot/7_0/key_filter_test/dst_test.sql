EVAL "assert(redis.call('DBSIZE') == 0)" 0
SELECT 1
EVAL "assert(redis.call('DBSIZE') == 0)" 0
SELECT 3
EVAL "assert(redis.call('DBSIZE') == 7 and redis.call('EXISTS', unpack(KEYS)) == 7)" 7 user:中文 counter item:12 "a,b*" a.b ab abc
EVAL "assert(redis.call('PTTL', KEYS[1]) > 0)" 1 user:中文
SELECT 4
EVAL "assert(redis.call('DBSIZE') == 1 and redis.call('HGET', KEYS[1], 'f') == 'v')" 1 user:hash
SELECT 0
