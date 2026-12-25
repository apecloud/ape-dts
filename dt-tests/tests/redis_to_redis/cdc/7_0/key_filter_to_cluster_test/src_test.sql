FLUSHDB
MSET user:{1}:a private:value user:{1}:b two
MSET private:{1}:a hidden private:{1}:b hidden
RENAME user:{1}:b user:{1}:renamed
PEXPIRE user:{1}:a 600000
MULTI
HSET user:{2}:hash f private:value
SET private:{2}:ignored hidden
EXEC
XADD user:{2}:stream 1-0 field value
XGROUP CREATE user:{2}:stream workers 0
SET private:{2}:last hidden
SET user:{2}:last done
