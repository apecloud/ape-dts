EVAL "assert(redis.call('GET', KEYS[1]) == 'original' and redis.call('GET', KEYS[2]) == 'protected')" 2 user:1 private:1
EVAL "assert(redis.call('EXISTS', KEYS[1]) == 0)" 1 user:after
