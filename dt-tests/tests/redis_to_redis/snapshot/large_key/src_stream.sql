EVAL "for i, v in ipairs(redis.call('LRANGE', KEYS[1], 0, -1)) do redis.call('XADD', KEYS[2], '100-' .. (i - 1), 'field', v) end" 2 {large-key}:list {large-key}:stream
