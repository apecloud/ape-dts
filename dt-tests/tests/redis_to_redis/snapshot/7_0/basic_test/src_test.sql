-------------------- string entries
-- SET
SET set_key_1 val_1
SET set_key_2_中文 val_2_中文
SET "set_key_3_  😀" "val_2_  😀"

-- MSET
MSET mset_key_1 val_1 mset_key_2_中文 val_2_中文 "mset_key_3_  😀" "val_3_  😀"

-------------------- hash entries
-- HSET
HSET hset_key_1 field_1 val_1
HSET hset_key_1 field_2_中文 val_2_中文
HSET hset_key_1 "field_3_  😀" "val_3_  😀"

-- HMSET
HMSET hmset_key_1 field_1 val_1 field_2_中文 val_2_中文 "field_3_  😀" "val_3_  😀"

-------------------- list entries
-- LPUSH
LPUSH list_key_1 val_1 
LPUSH list_key_1 val_2_中文
LPUSH list_key_1 "val_3_  😀"

-- RPUSH
RPUSH list_key_1 val_5 val_6  

-- LINSERT
LINSERT list_key_1 BEFORE val_1 val_7

-------------------- sets entries
-- SADD
SADD sets_key_1 val_1 val_2_中文 "val_3_  😀" val_5

-- SREM
SREM sets_key_1 val_5 

-------------------- zset entries
-- ZADD
ZADD zset_key_1 1 val_1 2 val_2_中文 3 "val_3_  😀"
ZINCRBY zset_key_1 5 val_1 

-------------------- stream entries
-- XADD
XADD stream_key_1 * field_1 val_1 field_2_中文 val_2_中文 "field_3_  😀" "val_3_  😀"
XADD "stream_key_2  中文😀" * field_1 val_1 field_2_中文 val_2_中文 "field_3_  😀" "val_3_  😀"

-- Four shared fields give 8 listpack elements for the header and 8 per record (8 + 8191 * 8 = 65,536).
CONFIG SET stream-node-max-bytes 16777216 stream-node-max-entries 8191
-- Cycle through 12 KiB of binary data so the 12 MiB stream stays above the rewrite threshold after compression.
EVAL "math.randomseed(23); local values = {}; for i = 1, 8 do local bytes = {}; for j = 1, 1536 do bytes[j] = string.char(math.random(0, 255)) end; values[i] = table.concat(bytes) end; for i = 1, 8191 do redis.call('XADD', KEYS[1], i .. '-0', 'seq', i, 'a', 0, 'b', 1, 'data', values[i % 8 + 1]) end" 1 listpack_key
CONFIG SET stream-node-max-bytes 4096 stream-node-max-entries 100
EVAL "redis.setresp(3); local info = redis.call('XINFO', 'STREAM', KEYS[1]).map; assert(info.length == 8191); assert(info['radix-tree-keys'] == 1); assert(#redis.call('DUMP', KEYS[1]) >= 10000000)" 1 listpack_key
