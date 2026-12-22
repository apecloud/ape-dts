FLUSHALL
RPUSH items stale
HSET fields old field
XADD events 10-0 stale field
