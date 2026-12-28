FLUSHDB
SET user:{1}:a private:value
SET user:{1}:b two
SET private:{1}:a hidden
SET private:{1}:b hidden
DEL user:{1}:b
SET user:{1}:renamed two
SET ape_dts_heartbeat_key source-only
PEXPIRE user:{1}:a 600000
MULTI
HSET user:{2}:hash f private:value
SET private:{2}:ignored hidden
EXEC
XADD user:{2}:stream 1-0 field value
XGROUP CREATE user:{2}:stream workers 0
SET private:{2}:last hidden
SET user:{2}:last done
