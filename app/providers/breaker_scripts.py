CLOCK_SCRIPT = """
local now

if ARGV[1] == "" then
    local server_time = redis.call("TIME")

    now = tonumber(server_time[1]) * 1000
        + math.floor(tonumber(server_time[2]) / 1000)
else
    now = tonumber(ARGV[1])
end
"""


ALLOW_SCRIPT = (
    CLOCK_SCRIPT
    + """
local key = KEYS[1]

local cooldown = tonumber(ARGV[2])
local probe_timeout = tonumber(ARGV[3])
local token = ARGV[4]

local state = redis.call(
    "HGET", key, "state"
) or "closed"

local generation = tonumber(
    redis.call("HGET", key, "generation") or "0"
)

if state == "closed" then
    return {1, generation, ""}
end

if state == "open" then
    local opened_at = tonumber(
        redis.call("HGET", key, "opened_at") or "0"
    )

    if now - opened_at < cooldown then
        return {0, generation, ""}
    end
elseif state == "half-open" then
    local deadline = tonumber(
        redis.call("HGET", key, "probe_deadline") or "0"
    )

    if now < deadline then
        return {0, generation, ""}
    end
else
    return redis.error_reply("Invalid breaker state")
end

-- Cool-down elapsed, or the previous probe expired.
-- Reserve a new exclusive probe.

generation = generation + 1

redis.call(
    "HSET", key,
    "state", "half-open",
    "generation", generation,
    "probe_token", token,
    "probe_deadline", now + probe_timeout
)

return {1, generation, token}
"""
)


RECORD_RESULT_SCRIPT = (
    CLOCK_SCRIPT
    + """
local key = KEYS[1]
local failures_key = KEYS[2]

local threshold = tonumber(ARGV[2])
local window = tonumber(ARGV[3])

local permit_generation = tonumber(ARGV[4])
local permit_token = ARGV[5]

local outcome = ARGV[6]
local failure_id = ARGV[7]

local state = redis.call(
    "HGET", key, "state"
) or "closed"

local generation = tonumber(
    redis.call("HGET", key, "generation") or "0"
)

-- Ignore results from an older breaker lifecycle.

if generation ~= permit_generation then
    return 0
end

local function open_breaker()
    redis.call(
        "HSET", key,
        "state", "open",
        "opened_at", now,
        "generation", generation + 1,
        "probe_token", "",
        "probe_deadline", 0
    )

    redis.call("DEL", failures_key)
end

local function close_breaker()
    redis.call(
        "HSET", key,
        "state", "closed",
        "opened_at", 0,
        "generation", generation + 1,
        "probe_token", "",
        "probe_deadline", 0
    )

    redis.call("DEL", failures_key)
end

if state == "half-open" then
    local active_token = redis.call(
        "HGET", key, "probe_token"
    )

    local deadline = tonumber(
        redis.call("HGET", key, "probe_deadline") or "0"
    )

    -- Only the current, unexpired probe can
    -- change the half-open state.

    if permit_token == ""
        or permit_token ~= active_token
        or now >= deadline then

        return 0
    end

    if outcome == "failure" then
        open_breaker()
    else
        close_breaker()
    end

    return 1
end

-- Results are accepted in the closed state
-- only for ordinary request permits.

if state ~= "closed" or permit_token ~= "" then
    return 0
end

-- Remove failures outside the sliding window.

redis.call(
    "ZREMRANGEBYSCORE",
    failures_key,
    "-inf",
    now - window
)

if outcome == "failure" then
    redis.call(
        "ZADD",
        failures_key,
        now,
        failure_id
    )

    -- Automatically remove unused failure history.
    redis.call("PEXPIRE", failures_key, window)

    local count = redis.call(
        "ZCARD", failures_key
    )

    if count >= threshold then
        open_breaker()
    end
end

return 1
"""
)


SNAPSHOT_SCRIPT = (
    CLOCK_SCRIPT
    + """
local key = KEYS[1]
local failures_key = KEYS[2]

local window = tonumber(ARGV[2])
local cooldown = tonumber(ARGV[3])

local state = redis.call(
    "HGET", key, "state"
) or "closed"

local generation = tonumber(
    redis.call("HGET", key, "generation") or "0"
)

local opened_at = tonumber(
    redis.call("HGET", key, "opened_at") or "0"
)

local probe_deadline = tonumber(
    redis.call("HGET", key, "probe_deadline") or "0"
)

local probe_token = redis.call(
    "HGET", key, "probe_token"
) or ""

local failure_count = redis.call(
    "ZCOUNT",
    failures_key,
    "(" .. tostring(now - window),
    now
)

local cooldown_remaining = 0

if state == "open" then
    cooldown_remaining = math.max(
        0,
        cooldown - (now - opened_at)
    )
end

local probe_remaining = 0
local probe_in_flight = 0

if state == "half-open"
    and probe_token ~= ""
    and probe_deadline > now then

    probe_in_flight = 1
    probe_remaining = probe_deadline - now
end

return {
    state,
    generation,
    opened_at,
    failure_count,
    cooldown_remaining,
    probe_in_flight,
    probe_remaining
}
"""
)
