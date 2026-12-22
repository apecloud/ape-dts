-- 48 binary members of 256 KiB each make a 12 MiB list.
EVAL "math.randomseed(23); for i = 1, 48 do local bytes = {string.char(i)}; for j = 2, 16384 do bytes[j] = string.char(math.random(0, 255)) end; redis.call('RPUSH', KEYS[1], string.rep(table.concat(bytes), 16)) end" 1 {large-key}:list
EVAL "assert(#redis.call('DUMP', KEYS[1]) >= 10 * 1024 * 1024)" 1 {large-key}:list
PEXPIRE {large-key}:list 600000
