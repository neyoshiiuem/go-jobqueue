package redisq

import "github.com/redis/go-redis/v9"

// All scripts receive the job hash key prefix as an argument and build job
// keys themselves. Every key shares the same {hash tag}, so in Redis Cluster
// they live in one slot and the scripts stay valid.
//
// Scores are Unix microseconds.

// ownsLease is prepended to scripts that act on an in-flight job. It checks
// that the job is in the in-flight set and that the caller's lease token
// matches. KEYS[1] must be the in-flight set, ARGV[1] the job ID, ARGV[2] the
// token and ARGV[3] the job key prefix.
const ownsLease = `
local id, token, jk = ARGV[1], ARGV[2], ARGV[3] .. ARGV[1]
if token == '' or not redis.call('ZSCORE', KEYS[1], id) or redis.call('HGET', jk, 'token') ~= token then
  return 0
end
`

// releaseUnique deletes the job's unique key mapping if this job holds it.
// Expects `uniq` (the unique hash key), `jk` and `id` in scope.
const releaseUnique = `
local function release_unique(uniq, jk, id)
  local key = redis.call('HGET', jk, 'unique_key')
  if key and key ~= '' and redis.call('HGET', uniq, key) == id then
    redis.call('HDEL', uniq, key)
  end
end
`

// KEYS: pending, unique
// ARGV: id, job key prefix, unique key, run_at score, field, value, ...
var enqueueScript = redis.NewScript(`
local id, jk, ukey = ARGV[1], ARGV[2] .. ARGV[1], ARGV[3]
if ukey ~= '' then
  local existing = redis.call('HGET', KEYS[2], ukey)
  if existing then return {existing, 0} end
  redis.call('HSET', KEYS[2], ukey, id)
end
redis.call('HSET', jk, unpack(ARGV, 5))
redis.call('ZADD', KEYS[1], ARGV[4], id)
return {id, 1}
`)

// KEYS: pending, inflight, dead, unique
// ARGV: now, lease_until, new token, job key prefix, max expired to reap
//
// Step 1 reaps jobs whose lease expired: back to pending, or to dead if the
// expired claim was their last attempt. Step 2 moves the earliest due pending
// job to the in-flight set, scored by its lease deadline, and returns it.
var claimScript = redis.NewScript(releaseUnique + `
local now, lease_until, token, prefix = ARGV[1], ARGV[2], ARGV[3], ARGV[4]

local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now, 'LIMIT', 0, tonumber(ARGV[5]))
for _, id in ipairs(expired) do
  local jk = prefix .. id
  redis.call('ZREM', KEYS[2], id)
  local attempts = tonumber(redis.call('HGET', jk, 'attempts'))
  if attempts then
    redis.call('HSET', jk, 'token', '', 'last_error', 'lease expired')
    if attempts >= tonumber(redis.call('HGET', jk, 'max_attempts')) then
      release_unique(KEYS[4], jk, id)
      redis.call('ZADD', KEYS[3], now, id)
    else
      redis.call('HSET', jk, 'run_at', now)
      redis.call('ZADD', KEYS[1], now, id)
    end
  end
end

while true do
  local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 1)
  if #ids == 0 then return false end
  local id = ids[1]
  local jk = prefix .. id
  redis.call('ZREM', KEYS[1], id)
  if redis.call('EXISTS', jk) == 1 then
    redis.call('ZADD', KEYS[2], lease_until, id)
    redis.call('HINCRBY', jk, 'attempts', 1)
    redis.call('HSET', jk, 'token', token)
    local fields = redis.call('HGETALL', jk)
    table.insert(fields, 1, id)
    return fields
  end
  -- Orphaned ID without a job hash: drop it and keep looking.
end
`)

// KEYS: inflight
// ARGV: id, token, job key prefix, lease_until
var heartbeatScript = redis.NewScript(ownsLease + `
redis.call('ZADD', KEYS[1], 'XX', ARGV[4], id)
return 1
`)

// KEYS: inflight, unique
// ARGV: id, token, job key prefix
var ackScript = redis.NewScript(releaseUnique + ownsLease + `
redis.call('ZREM', KEYS[1], id)
release_unique(KEYS[2], jk, id)
redis.call('DEL', jk)
return 1
`)

// KEYS: inflight, pending
// ARGV: id, token, job key prefix, run_at, error message
var retryScript = redis.NewScript(ownsLease + `
redis.call('ZREM', KEYS[1], id)
redis.call('HSET', jk, 'run_at', ARGV[4], 'last_error', ARGV[5], 'token', '')
redis.call('ZADD', KEYS[2], ARGV[4], id)
return 1
`)

// KEYS: inflight, dead, unique
// ARGV: id, token, job key prefix, now, error message
var killScript = redis.NewScript(releaseUnique + ownsLease + `
redis.call('ZREM', KEYS[1], id)
redis.call('HSET', jk, 'last_error', ARGV[5], 'token', '')
release_unique(KEYS[3], jk, id)
redis.call('ZADD', KEYS[2], ARGV[4], id)
return 1
`)

// KEYS: dead, pending, unique
// ARGV: id, job key prefix, now
var retryDeadScript = redis.NewScript(`
local id, jk, now = ARGV[1], ARGV[2] .. ARGV[1], ARGV[3]
if not redis.call('ZSCORE', KEYS[1], id) then return 0 end
local key = redis.call('HGET', jk, 'unique_key')
if key and key ~= '' then
  if redis.call('HEXISTS', KEYS[3], key) == 1 then
    -- Another job took the key while this one was dead; it keeps it.
    redis.call('HSET', jk, 'unique_key', '')
  else
    redis.call('HSET', KEYS[3], key, id)
  end
end
redis.call('ZREM', KEYS[1], id)
redis.call('HSET', jk, 'attempts', 0, 'run_at', now)
redis.call('ZADD', KEYS[2], now, id)
return 1
`)
