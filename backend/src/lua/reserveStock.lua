-- PulseStream Atomic Stock Reservation & Per-User Rate Limit Script
-- KEYS[1] = stock key (e.g. "stock:item_1")
-- KEYS[2] = per-user rate limit key (e.g. "rate:user:<userId>")
-- ARGV[1] = quantity to reserve (integer >= 1)
-- ARGV[2] = max requests per rate-limit window (e.g. 8)
-- ARGV[3] = rate-limit window TTL in seconds (e.g. 10)
--
-- Returns array: { status, remainingStock, rateCount }
-- status: "OK" | "RATE_LIMITED" | "OUT_OF_STOCK"

local stockKey = KEYS[1]
local rateKey = KEYS[2]

local qty = tonumber(ARGV[1]) or 1
local maxReq = tonumber(ARGV[2]) or 8
local windowSec = tonumber(ARGV[3]) or 10

-- 1. Enforce per-user sliding/fixed window rate limit atomically
local currentRate = redis.call("INCR", rateKey)
if currentRate == 1 then
  redis.call("EXPIRE", rateKey, windowSec)
end

local currentStock = tonumber(redis.call("GET", stockKey))
if not currentStock then
  currentStock = 0
end

if currentRate > maxReq then
  return { "RATE_LIMITED", currentStock, currentRate }
end

-- 2. Atomically validate and decrement stock (zero negative stock guaranteed)
if currentStock < qty or currentStock <= 0 then
  return { "OUT_OF_STOCK", currentStock, currentRate }
end

local remaining = redis.call("DECRBY", stockKey, qty)
return { "OK", remaining, currentRate }
