EVAL "assert(redis.call('GET', KEYS[1]) == 'protected')" 1 private:1
