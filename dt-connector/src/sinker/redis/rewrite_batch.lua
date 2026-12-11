-- Build an isolated key in bounded batches. Expire abandoned builds after an hour.
local key = KEYS[1]
local exists = redis.call('EXISTS', key) == 1
if (ARGV[1] == 'first') == exists then
    return redis.error_reply('unexpected Redis rewrite staging key state')
end
local i = 2
while i <= #ARGV do
    local last = i + 1 + tonumber(ARGV[i + 1])
    redis.call(ARGV[i], key, unpack(ARGV, i + 2, last))
    if i == 2 then
        redis.call('PEXPIRE', key, 3600000)
    end
    i = last + 1
end
return 1
