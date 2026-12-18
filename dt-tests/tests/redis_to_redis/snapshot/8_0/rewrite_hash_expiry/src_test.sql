-- Exercise both listpack and hash table encodings, with and without field deadlines.
HSET compact permanent one expiring two
HPEXPIRE compact 600000 FIELDS 1 expiring
HSET expanded permanent abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdef expiring two
HPEXPIRE expanded 600000 FIELDS 1 expiring
PEXPIRE expanded 900000
