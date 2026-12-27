-- Atomic Dual Token-Bucket Rate Limiter (RPM + TPM) for Redis Cluster
-- KEYS[1]: ratelimit:{tenant_id}:bucket
-- ARGV[1]: mode ("acquire" | "reconcile")
-- ARGV[2]: max_rpm
-- ARGV[3]: max_tpm
-- ARGV[4]: now_ms
-- ARGV[5]: token_amount (estimated_tokens on acquire; delta_actual_minus_est on reconcile)

local key = KEYS[1]
local mode = ARGV[1]
local max_rpm = tonumber(ARGV[2])
local max_tpm = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])
local amount = tonumber(ARGV[5])

local data = redis.call("HMGET", key, "rpm", "tpm", "last_ms")
local rpm = tonumber(data[1]) or max_rpm
local tpm = tonumber(data[2]) or max_tpm
local last_ms = tonumber(data[3]) or now_ms

local elapsed_min = math.max(0, now_ms - last_ms) / 60000.0
rpm = math.min(max_rpm, rpm + elapsed_min * max_rpm)
tpm = math.min(max_tpm, tpm + elapsed_min * max_tpm)

if mode == "reconcile" then
    -- Adjust bucket after streaming completes: negative amount refunds over-estimated prompt tokens
    tpm = math.max(0, math.min(max_tpm, tpm - amount))
    redis.call("HMSET", key, "rpm", rpm, "tpm", tpm, "last_ms", now_ms)
    redis.call("PEXPIRE", key, 120000)
    return {1, math.floor(rpm), math.floor(tpm)}
end

if rpm < 1.0 or tpm < amount then
    redis.call("HMSET", key, "rpm", rpm, "tpm", tpm, "last_ms", now_ms)
    return {0, math.floor(rpm), math.floor(tpm)}
end

rpm = rpm - 1.0
tpm = tpm - amount
redis.call("HMSET", key, "rpm", rpm, "tpm", tpm, "last_ms", now_ms)
redis.call("PEXPIRE", key, 120000)
return {1, math.floor(rpm), math.floor(tpm)}
