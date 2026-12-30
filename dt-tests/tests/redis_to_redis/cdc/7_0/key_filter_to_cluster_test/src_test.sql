FLUSHDB
SET user:{1}:a private:value
SET user:{1}:b two
SET private:{1}:a synced
SET private:{1}:b synced
RENAME user:{1}:b user:{1}:renamed
SET ape_dts_heartbeat_key synced
PEXPIRE user:{1}:a 600000
MULTI
HSET user:{2}:hash f private:value
SET private:{2}:ignored synced
EXEC
XADD user:{2}:stream 1-0 field value
XGROUP CREATE user:{2}:stream workers 0
SET private:{2}:last synced
SET user:{2}:last done
