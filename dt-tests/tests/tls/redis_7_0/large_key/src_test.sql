-- Generate five distinct 224 KiB binary members so RDB compression cannot shrink the list below 1 MiB.
EVAL "math.randomseed(23); for i = 1, 5 do local bytes = {tostring(i)}; for j = 2, 224 * 1024 do bytes[j] = string.char(math.random(0, 255)) end; redis.call('RPUSH', KEYS[1], table.concat(bytes)) end" 1 {large-key}:list

-- Reuse those bytes for each collection and for a single large string.
EVAL "for i, v in ipairs(redis.call('LRANGE', KEYS[1], 0, -1)) do redis.call('HSET', KEYS[2], i - 1, v); redis.call('SADD', KEYS[3], v); redis.call('ZADD', KEYS[4], i - 1, v); redis.call('APPEND', KEYS[5], v) end" 5 {large-key}:list {large-key}:hash {large-key}:set {large-key}:zset {large-key}:string
SET {large-key}:small "ordinary restore"
PEXPIRE {large-key}:list 600000

EVAL "for i, v in ipairs(redis.call('LRANGE', KEYS[1], 0, -1)) do redis.call('XADD', KEYS[2], '100-' .. (i - 1), 'field', v) end" 2 {large-key}:list {large-key}:stream
