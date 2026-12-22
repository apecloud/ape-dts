-- 48 binary members of 256 KiB each make a 12 MiB list.
EVAL "math.randomseed(23); for i = 1, 48 do local bytes = {string.char(i)}; for j = 2, 16384 do bytes[j] = string.char(math.random(0, 255)) end; redis.call('RPUSH', KEYS[1], string.rep(table.concat(bytes), 16)) end" 1 {large-key}:list
EVAL "assert(#redis.call('DUMP', KEYS[1]) >= 10 * 1024 * 1024)" 1 {large-key}:list

-- Each collection uses the same binary values and stays in the same cluster slot.
EVAL "for i, v in ipairs(redis.call('LRANGE', KEYS[1], 0, -1)) do redis.call('HSET', KEYS[2], i - 1, v); redis.call('SADD', KEYS[3], v); redis.call('ZADD', KEYS[4], i - 1, v); redis.call('APPEND', KEYS[5], v) end" 5 {large-key}:list {large-key}:hash {large-key}:set {large-key}:zset {large-key}:string
SET {large-key}:small "small value"
RPUSH {large-key}:small-list one two three
PEXPIRE {large-key}:list 600000
EVAL "for i, v in ipairs(redis.call('LRANGE', KEYS[1], 0, -1)) do redis.call('XADD', KEYS[2], '100-' .. (i - 1), 'field', v) end" 2 {large-key}:list {large-key}:stream
