FLUSHALL
RPUSH {large-key}:list stale
RPUSH {large-key}:small-list stale
HSET {large-key}:hash stale field
