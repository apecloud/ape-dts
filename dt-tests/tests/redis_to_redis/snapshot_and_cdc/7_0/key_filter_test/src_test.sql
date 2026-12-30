RPUSH user:list c
INCR counter
MSET item:1 new other second
RENAME other item:2
SET user:tmp:1 ok
RENAME user:tmp:1 user:created
SELECT 1
SET user:db1-cdc skip
