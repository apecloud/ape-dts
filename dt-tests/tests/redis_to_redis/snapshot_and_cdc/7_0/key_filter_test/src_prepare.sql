FLUSHALL
RPUSH user:list a b
PEXPIRE user:list 600000
RPUSH user:tmp:list x y
PEXPIRE user:tmp:list 600000
SET counter 10
SET other 1
SET item:1 old
SELECT 1
SET user:db1 skip
SELECT 0
