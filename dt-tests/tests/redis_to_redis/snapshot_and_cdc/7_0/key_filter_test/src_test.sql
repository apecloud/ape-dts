RPUSH user:list c
INCR counter
MSET item:1 new item:2 second
MSET other 2 user:tmp:1 skip
HSET user:tmp:hash field value
SET user:created ok
SELECT 1
SET user:db1-cdc skip
