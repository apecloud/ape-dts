-- Keep all 65,536 members in one ziplist. The 300-byte head forces 0xfe on the second member.
CONFIG SET list-max-ziplist-entries 65536
CONFIG SET list-max-ziplist-value 300
EVAL "redis.call('RPUSH', KEYS[1], string.rep('x', 300))" 1 ziplist_key
-- Cycle through 12 KiB of binary data so the 12 MiB list stays above the rewrite threshold after compression.
EVAL "math.randomseed(23); local values = {}; for i = 1, 64 do local bytes = {}; for j = 1, 192 do bytes[j] = string.char(math.random(0, 255)) end; values[i] = table.concat(bytes) end; for i = 1, 65535 do redis.call('RPUSH', KEYS[1], i .. values[i % 64 + 1]) end" 1 ziplist_key
CONFIG SET list-max-ziplist-entries 512
CONFIG SET list-max-ziplist-value 64
EVAL "assert(redis.call('LLEN', KEYS[1]) == 65536); assert(redis.call('OBJECT', 'ENCODING', KEYS[1]) == 'ziplist'); assert(#redis.call('DUMP', KEYS[1]) >= 10000000)" 1 ziplist_key
