FLUSHALL
RPUSH items one two
SET counter 10
HSET fields first value
XADD events 1-0 field first
XADD events 2-0 field second
XADD events 3-0 field third
XDEL events 2-0
XGROUP CREATE events workers 1-0 ENTRIESREAD 1
XGROUP CREATECONSUMER events workers idle
XCLAIM events workers active 0 1-0 3-0 FORCE
XADD large-ids 9223372036854775807-1 field first
XADD large-ids 9223372036854775808-0 field second
PEXPIRE items 600000
