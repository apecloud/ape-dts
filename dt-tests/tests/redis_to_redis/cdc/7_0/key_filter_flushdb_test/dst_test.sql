EVAL "assert(redis.call('DBSIZE') == 1 and redis.call('GET', KEYS[1]) == 'synced')" 1 after
