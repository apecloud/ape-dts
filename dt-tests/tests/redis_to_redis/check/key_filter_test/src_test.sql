SET user:equal same
SET user:changed source
SET user:missing source
SET user:tmp:missing skip
SET user:tmp:changed skip
SET other skip
EVAL "redis.call('SET', 'bin:' .. string.char(255), 'hit'); redis.call('SET', 'bin:' .. string.char(254), 'skip')" 0
SELECT 1
SET user:db1 skip
SELECT 0
SELECT 5
SET ape_dts_heartbeat_key source-only
SELECT 0
