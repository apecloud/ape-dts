SET user:中文 value
PEXPIRE user:中文 600000
SET user:tmp:1 excluded
SET User:1 wrong-case
SET counter 10
SET ape_dts_heartbeat_key source-only
SET counter2 wrong-suffix
SET item:12 hit
SET item:123 miss
SET "a,b*" literal
SET "a,b1" miss
SET a.b exact
SET axb miss
SET ab empty
SET abc one
SET abcd two
SELECT 1
SET user:db1 ignored
SELECT 2
HSET user:hash f v
HSET user:tmp:hash f skip
SELECT 0
