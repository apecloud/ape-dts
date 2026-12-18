-- Module data and stream metadata that cannot be rebuilt by replaying live entries.
JSON.SET doc $ '{"values":[1,2,3]}'
XGROUP CREATE empty group 0-0 MKSTREAM
XADD events 1-0 field first
XADD events 2-0 field second
XGROUP CREATE events group 0-0
XCLAIM events group worker 0 1-0 FORCE
XDEL events 1-0
RPUSH list one two three
