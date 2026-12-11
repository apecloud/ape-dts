local temp, dest = KEYS[1], KEYS[2]
if redis.call('EXISTS', temp) == 0 then
    return redis.error_reply('missing Redis rewrite staging key')
end
if ARGV[1] ~= '0' then
    redis.call('PEXPIREAT', temp, ARGV[1])
    if redis.call('EXISTS', temp) == 0 then
        return 0
    end
end
local result = redis.pcall(ARGV[2], temp, dest)
if type(result) == 'table' and result.err then
    redis.call('DEL', temp)
    return result
end
if result == 0 then
    redis.call('DEL', temp)
    return redis.error_reply('BUSYKEY Target key name already exists')
end
if ARGV[1] == '0' then
    redis.call('PERSIST', dest)
end
return 1
