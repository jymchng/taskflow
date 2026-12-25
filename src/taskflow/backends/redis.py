"""Redis backend: distributed queues, persistence, results and coordination.

Scope (PRD 18.3): distributed task execution, high-throughput queueing,
multi-worker deployments. All multi-step operations use **Lua scripts**
(atomic server-side execution); Redis 5+ with Lua scripting is required.

Data layout (prefix configurable, default ``taskflow``):

* ready messages: ``{p}:q:{queue}:ready:{priority}`` lists (LPUSH/RPOP =>
  FIFO within a priority; higher priority claimed first);
* delayed messages: ``{p}:q:{queue}:delayed`` sorted set (score = ready time);
* in-flight: ``{p}:q:{queue}:processing`` sorted set (score = lease expiry);
* per-queue fences: monotonically increasing claim counters (fencing tokens).

Limitations (documented, honest): Redis persistence stores records as hashes
with secondary indexes; rich ad-hoc queries (multi-filter pagination) are
better served by the PostgreSQL backend. Queue pause state and statistics are
runtime-only.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from datetime import datetime, timedelta
from typing import Any

from taskflow._utils import from_epoch, new_id, new_token, to_utc, utcnow
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import ClaimedMessage, LeaseInfo, QueueStats, TaskMessage
from taskflow.core.states import ExecutionStatus, ScheduleStatus, TaskState
from taskflow.exceptions import BackendUnavailableError, MessageNotFoundError, SerializationError
from taskflow.persistence.models import (
    AuditRecord,
    CheckpointRecord,
    DeadLetterRecord,
    EventRecord,
    ExecutionClaim,
    ExecutionRecord,
    OutboxRecord,
    ScheduleRecord,
    WorkerRecord,
)
from taskflow.persistence.protocols import (
    FINISHED_STATES,
    FINISHED_WORKFLOWS,
    InvocationFilter,
    Page,
    PersistenceCapabilities,
)
from taskflow.persistence.workflow_documents import (
    dump_workflow_document,
    load_workflow_document,
)
from taskflow.queue.capabilities import QueueCapabilities
from taskflow.results.protocols import ResultRecord
from taskflow.secrets import redact_url
from taskflow.serialization.json_serializer import JSONSerializer

__all__ = [
    "RedisCoordination",
    "RedisPersistence",
    "RedisQueue",
    "RedisResultStore",
]

_LUA_CHECK = "return 1"


def _default_client(url: str, **kwargs: Any) -> Any:
    import redis.asyncio as aioredis

    return aioredis.from_url(url, decode_responses=True, **kwargs)


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


# ====================================================================== #
# Lua scripts
# ====================================================================== #
_LUA_PROMOTE = """
local moved = 0
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, member in ipairs(due) do
  local ok, payload = pcall(cjson.decode, member)
  local prio = 0
  if ok and payload.priority then prio = tonumber(payload.priority) end
  local label = string.format('%.0f', prio)
  redis.call('LPUSH', KEYS[2] .. ':' .. label, member)
  redis.call('ZADD', KEYS[3], prio, label)
  redis.call('ZREM', KEYS[1], member)
  moved = moved + 1
end
return moved
"""

# One snapshot: read one by one, a message moving between the structures could be
# in none of the counts, and a queue that holds work would look empty.
_LUA_STATS = """
local ready = 0
for _, priority in ipairs(redis.call('ZRANGE', KEYS[2], 0, -1)) do
  ready = ready + redis.call('LLEN', KEYS[1] .. ':' .. priority)
end
return {ready, redis.call('ZCARD', KEYS[3]), redis.call('ZCARD', KEYS[4]),
        redis.call('EXISTS', KEYS[5])}
"""

# KEYS[3] is the queue's priority index: a sorted set of the priorities that may
# have ready messages, kept up to date by every push. Priority 0 is always tried
# because versions without the index push there most. Exhausted priorities stay
# listed (cheap, and it helps those versions) until there are more than 64.
# KEYS[4] counts deliveries per message; KEYS[5] holds the fence of each message's
# current claim (see _LUA_OWNED_FN).
_LUA_CLAIM = """
local processing = KEYS[1]
local now = tonumber(ARGV[1])
local lease = tonumber(ARGV[2])
redis.call('ZADD', KEYS[3], 'NX', 0, '0')
local priorities = redis.call('ZREVRANGE', KEYS[3], 0, -1)
for _, priority in ipairs(priorities) do
  local member = redis.call('RPOP', KEYS[2] .. ':' .. priority)
  if member then
    local fence = redis.call('INCR', processing .. ':fence')
    redis.call('ZADD', processing, now + lease, member)
    local ok, payload = pcall(cjson.decode, member)
    local deliveries = 1
    if ok then
      deliveries = redis.call('HINCRBY', KEYS[4], payload.id, 1)
      redis.call('HSET', KEYS[5], payload.id, string.format('%.0f', fence))
    end
    return {member, fence, deliveries}
  end
  if #priorities > 64 then redis.call('ZREM', KEYS[3], priority) end
end
return nil
"""

# Seconds between keyspace scans for messages pushed by versions without the
# priority index (rolling upgrades). One client per interval scans for all.
_PRIORITY_SCAN_INTERVAL = 10.0

_LUA_RECOVER = """
local recovered = 0
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]), 'LIMIT', 0, tonumber(ARGV[2]))
for _, member in ipairs(expired) do
  local ok, payload = pcall(cjson.decode, member)
  local prio = 0
  if ok and payload.priority then prio = tonumber(payload.priority) end
  local label = string.format('%.0f', prio)
  redis.call('LPUSH', KEYS[2] .. ':' .. label, member)
  redis.call('ZADD', KEYS[3], prio, label)
  redis.call('ZREM', KEYS[1], member)
  recovered = recovered + 1
end
return recovered
"""

# Scripts using this share KEYS: in-flight set, delivery counts, claim fences; and
# ARGV: member, message id, then the caller's fence and delivery count ('' for a
# caller that names no claim and means whichever is in flight).
# The fence never repeats. The count catches claims made by versions that do not
# record a fence and so leave the one of an earlier claim behind.
_LUA_OWNED_FN = """
local function owned()
  if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then return false end
  if ARGV[3] == '' then return true end
  if redis.call('HGET', KEYS[3], ARGV[2]) ~= ARGV[3] then return false end
  local count = redis.call('HGET', KEYS[2], ARGV[2])
  return not count or count == ARGV[4]
end
"""

_LUA_RENEW = (
    _LUA_OWNED_FN
    + """
if not owned() then return 0 end
redis.call('ZADD', KEYS[1], 'GT', 'XX', tonumber(ARGV[5]), ARGV[1])
return 1
"""
)

_LUA_ACK = (
    _LUA_OWNED_FN
    + """
if not owned() then return 0 end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[2])
redis.call('HDEL', KEYS[3], ARGV[2])
return 1
"""
)

# Reserves an idempotency key together with its invocation record, so a reserved
# key always leads to a readable record. Returns the existing invocation id, or
# nil when this call took the key.
_LUA_RESERVE_IDEMPOTENT = """
local existing = redis.call('GET', KEYS[1])
if existing and redis.call('EXISTS', KEYS[2] .. ':' .. existing) == 1 then return existing end
redis.call('SET', KEYS[1], ARGV[1], 'PX', tonumber(ARGV[2]))
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[1])
redis.call('SADD', KEYS[4], ARGV[1])
redis.call('HSET', KEYS[2] .. ':' .. ARGV[1], unpack(ARGV, 4))
return nil
"""

# Moves an in-flight message to the delayed set or its ready list, or drops it.
# A caller whose lease was taken over by a later delivery must not touch it.
_LUA_REJECT = (
    _LUA_OWNED_FN
    + """
if not owned() then return 0 end
local member, id, target, value = ARGV[1], ARGV[2], ARGV[5], ARGV[6]
if target == 'delayed' then
  redis.call('ZADD', KEYS[4], value, member)
elseif target == 'ready' then
  redis.call('LPUSH', KEYS[5] .. ':' .. value, member)
  redis.call('ZADD', KEYS[6], value, value)
else
  redis.call('HDEL', KEYS[2], id)
end
redis.call('ZREM', KEYS[1], member)
redis.call('HDEL', KEYS[3], id)
return 1
"""
)

# Outbox scripts share KEYS: pending list, in-flight list, claims by record id.
# Every in-flight record has a claim with an expiry, so a dispatcher that dies or
# gives up at any point only delays its records.
_LUA_OUTBOX_RECOVER_FN = """
local function record_id(raw)
  local ok, data = pcall(cjson.decode, raw)
  return ok and data.id or raw
end
-- Returns expired records to the pending list. Records without a claim were left
-- by older versions, whose dispatcher may still be busy: they get *adopt* first.
local function recover(now, adopt)
  local recovered = {}
  local records = redis.call('LRANGE', KEYS[2], 0, 999)
  for i = #records, 1, -1 do
    local id = record_id(records[i])
    local claim = redis.call('HGET', KEYS[3], id)
    if claim then
      if (tonumber(cjson.decode(claim).lease_expires) or 0) <= now then
        redis.call('LPUSH', KEYS[1], records[i])
        redis.call('LREM', KEYS[2], 1, records[i])
        redis.call('HDEL', KEYS[3], id)
        table.insert(recovered, 1, records[i])
      end
    elseif adopt then
      redis.call('HSET', KEYS[3], id, adopt)
    end
  end
  return recovered
end
"""

_LUA_OUTBOX_RECOVER = _LUA_OUTBOX_RECOVER_FN + "return recover(tonumber(ARGV[1]), nil)"

_LUA_OUTBOX_CONSUME = (
    _LUA_OUTBOX_RECOVER_FN
    + """
recover(tonumber(ARGV[1]), ARGV[4])
local consumed = {}
for _ = 1, tonumber(ARGV[2]) do
  local raw = redis.call('LPOP', KEYS[1])
  if not raw then break end
  redis.call('RPUSH', KEYS[2], raw)
  redis.call('HSET', KEYS[3], record_id(raw), ARGV[3])
  table.insert(consumed, raw)
end
return consumed
"""
)

_LUA_OUTBOX_RELEASE = """
if redis.call('LREM', KEYS[2], 1, ARGV[1]) == 0 then return 0 end
redis.call('LPUSH', KEYS[1], ARGV[2])
redis.call('HDEL', KEYS[3], ARGV[3])
return 1
"""

# Lease of outbox records consumed without an explicit one, in seconds.
_OUTBOX_LEASE_SECONDS = 30.0

_LUA_CAS = """
local key = KEYS[1]
local idx_prefix = KEYS[2]
local member = ARGV[3]
local current = redis.call('HGET', key, 'status')
for i = 4, #ARGV do
  if current == ARGV[i] then
    local fields = cjson.decode(ARGV[2])
    for k, v in pairs(fields) do redis.call('HSET', key, k, cjson.encode(v)) end
    redis.call('HSET', key, 'updated_at', cjson.encode(tonumber(ARGV[1])))
    local new_status = fields['status']
    if new_status then
      local old = cjson.decode(current)
      if old ~= new_status then
        redis.call('SREM', idx_prefix .. ':' .. old, member)
        redis.call('SADD', idx_prefix .. ':' .. new_status, member)
      end
    end
    return 1
  end
end
return 0
"""

# Execution hash fields hold JSON, so a running status is stored quoted.
# The fence is the last argument; it can never equal a quoted state name, so
# the expected-state loop of _LUA_CAS skips it.
_LUA_CAS_OWNED = (
    """
if redis.call('HGET', KEYS[3], 'status') ~= '"running"' then return 0 end
if redis.call('HGET', KEYS[3], 'fence') ~= ARGV[#ARGV] then return 0 end
"""
    + _LUA_CAS
)



def _with_effects(cas: str, position: str) -> str:
    """*cas*, plus an outbox message and a dead letter if it succeeds.

    The last three keys are the outbox, the dead letter and the list of all dead
    letters. ``ARGV[position]`` holds both as JSON whose leaves are the strings
    to store. It never equals a quoted state name, so _LUA_CAS skips it.
    """
    return f"""
local function cas()
{cas}
end
if cas() == 0 then return 0 end
local effects = cjson.decode(ARGV[{position}])
if effects.dispatch then redis.call('RPUSH', KEYS[#KEYS - 2], effects.dispatch) end
if effects.dead_letter then
  for field, value in pairs(effects.dead_letter) do
    redis.call('HSET', KEYS[#KEYS - 1], field, value)
  end
  redis.call('LPUSH', KEYS[#KEYS], effects.dead_letter_id)
end
return 1
"""


_LUA_CAS_EFFECTS = _with_effects(_LUA_CAS, "#ARGV")
_LUA_CAS_OWNED_EFFECTS = _with_effects(_LUA_CAS_OWNED, "#ARGV - 1")  # the fence is last

_LUA_START_EXECUTION = """
for _, id in ipairs(redis.call('LRANGE', KEYS[2], 0, -1)) do
  local earlier = ARGV[1] .. id
  if redis.call('HGET', earlier, 'status') == '"running"' then
    redis.call('HSET', earlier, 'status', '"lost"', 'finished_at', ARGV[3])
  end
end
redis.call('HSET', KEYS[1], unpack(ARGV, 4))
redis.call('RPUSH', KEYS[2], ARGV[2])
return 1
"""

# Takes the arguments of _LUA_START_EXECUTION plus the invocation (KEYS[3]) and
# the prefix of the status index (KEYS[4]).
_LUA_CLAIM_INVOCATION = (
    """
local status = redis.call('HGET', KEYS[3], 'status')
if status == '"claimed"' then
  for _, id in ipairs(redis.call('LRANGE', KEYS[2], 0, -1)) do
    local lease = redis.call('HMGET', ARGV[1] .. id, 'status', 'lease_expires')
    if lease[1] == '"running"' and (tonumber(lease[2] or '') or 0) > tonumber(ARGV[3]) then
      return 0
    end
  end
elseif status ~= '"queued"' then
  return 0
end
local execution = {}
for i = 4, #ARGV, 2 do execution[ARGV[i]] = ARGV[i + 1] end
local member = cjson.decode(execution['invocation_id'])
redis.call('HSET', KEYS[3], 'status', '"claimed"', 'worker_id', execution['worker_id'],
           'attempts', execution['attempt'], 'updated_at', ARGV[3])
redis.call('SREM', KEYS[4] .. ':' .. cjson.decode(status), member)
redis.call('SADD', KEYS[4] .. ':claimed', member)
"""
    + _LUA_START_EXECUTION
)

_LUA_RENEW_EXECUTION = """
if redis.call('HGET', KEYS[1], 'status') ~= '"running"' then return 0 end
if redis.call('HGET', KEYS[1], 'fence') ~= ARGV[1] then return 0 end
redis.call('HSET', KEYS[1], 'lease_expires', ARGV[2])
return 1
"""

# Requeues the invocation in the same step: an execution that is no longer
# running is not looked at again. Takes the arguments of _LUA_CAS and the
# execution (KEYS[3]).
_LUA_EXPIRE_EXECUTION = (
    """
if redis.call('HGET', KEYS[3], 'status') ~= '"running"' then return 0 end
local lease = tonumber(redis.call('HGET', KEYS[3], 'lease_expires') or '')
if not lease or lease > tonumber(ARGV[1]) then return 0 end
redis.call('HSET', KEYS[3], 'status', '"lost"', 'finished_at', ARGV[1])
local function requeue()
"""
    + _LUA_CAS
    + """
end
requeue()
return 1
"""
)

# Invocation states whose attempt recovery has to find at once: the task is
# stuck until its running execution is declared lost.
_RECOVERY_STATES = (TaskState.CLAIMED, TaskState.RUNNING, TaskState.RETRYING)

# Unfinished invocations looked up per pipeline, and keys one recovery call
# visits in its walk through the keyspace.
_RECOVERY_BATCH = 200
_RECOVERY_SCAN_COUNT = 5000

# Due entries one claim script call may examine on top of its claim limit.
_CLAIM_SCAN_BUDGET = 1000

# The due set holds active schedules only, scored by the time they become
# claimable. Every examined entry therefore leaves the due range: it is claimed
# or leased elsewhere (rescored to its lease expiry) or not active (removed), so
# entries that cannot be claimed never hide the ones behind them.
# Returns {examined, claimed ids}.
_LUA_CLAIM_SCHEDULES = """
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[4])
local claimed = {}
local examined = 0
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, limit + tonumber(ARGV[5]))
for _, id in ipairs(due) do
  if #claimed >= limit then break end
  examined = examined + 1
  local key = KEYS[2] .. ':' .. id
  local status_raw = redis.call('HGET', key, 'status')
  local status = nil
  if status_raw and status_raw ~= 'null' then status = cjson.decode(status_raw) end
  if status == 'active' then
    local locked_raw = redis.call('HGET', key, 'locked_by')
    local locked_by = nil
    if locked_raw and locked_raw ~= 'null' then locked_by = cjson.decode(locked_raw) end
    local lease_raw = redis.call('HGET', key, 'lease_expires')
    local lease_expires = nil
    if lease_raw and lease_raw ~= 'null' then lease_expires = tonumber(cjson.decode(lease_raw)) end
    local free = (locked_by == nil or locked_by == '') or (lease_expires == nil) or (lease_expires <= now)
    if free then
      lease_expires = now + tonumber(ARGV[3])
      redis.call('HSET', key, 'locked_by', cjson.encode(ARGV[2]), 'lease_expires', cjson.encode(lease_expires))
      table.insert(claimed, id)
    end
    redis.call('ZADD', KEYS[1], lease_expires, id)
  else
    redis.call('ZREM', KEYS[1], id)
  end
end
return {examined, claimed}
"""

_LUA_SCHEDULE_STATUS = """
local key = KEYS[1]
if redis.call('EXISTS', key) == 0 then return 0 end
redis.call('HSET', key, 'status', cjson.encode(ARGV[1]))
redis.call('HINCRBY', key, 'revision', 1)
local next_run = redis.call('HGET', key, 'next_run_at')
if ARGV[1] == 'active' and next_run and next_run ~= 'null' then
  redis.call('ZADD', KEYS[2], next_run, ARGV[2])
else
  redis.call('ZREM', KEYS[2], ARGV[2])
end
return 1
"""

# ARGV: expected revision ('' = must not exist), id, due time ('' = not due),
# then field/value pairs.
_LUA_COMPARE_AND_SAVE_SCHEDULE = """
local key = KEYS[1]
if ARGV[1] == '' then
  if redis.call('EXISTS', key) == 1 then return 0 end
else
  local revision = redis.call('HGET', key, 'revision')
  if not revision or cjson.decode(revision) ~= tonumber(ARGV[1]) then return 0 end
end
redis.call('HSET', key, unpack(ARGV, 4))
if ARGV[3] ~= '' then
  redis.call('ZADD', KEYS[2], ARGV[3], ARGV[2])
else
  redis.call('ZREM', KEYS[2], ARGV[2])
end
redis.call('SADD', KEYS[3], ARGV[2])
return 1
"""

_LUA_RELEASE_SCHEDULE = """
local key = KEYS[1]
local current = redis.call('HGET', key, 'locked_by')
if not current or current ~= cjson.encode(ARGV[1]) then return 0 end
if ARGV[7] ~= '' then
  local revision = redis.call('HGET', key, 'revision')
  if revision and cjson.decode(revision) ~= tonumber(ARGV[7]) then
    return 0  -- stale claim: keep the lease, lease expiry recovers
  end
end
redis.call('HSET', key, 'locked_by', cjson.encode(''), 'next_run_at', cjson.encode(tonumber(ARGV[2])), 'run_count', cjson.encode(tonumber(ARGV[3])), 'last_run_at', cjson.encode(tonumber(ARGV[4])), 'updated_at', cjson.encode(tonumber(ARGV[5])))
redis.call('HINCRBY', key, 'revision', 1)
if ARGV[6] ~= '' then redis.call('HSET', key, 'status', cjson.encode(ARGV[6])) end
if redis.call('HGET', key, 'status') == cjson.encode('active') then
  redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), KEYS[3])
else
  redis.call('ZREM', KEYS[2], KEYS[3])
end
return 1
"""

# How long an abandoned iter_workflows() copy of ids stays in Redis.
_WORKFLOW_ITER_TTL = 3600

# Invocations checked, and deleted, per script call.
_RETENTION_BATCH = 50

# KEYS[1] is the key prefix. ARGV: the cutoff time, then invocation ids. Uses the
# latest of the three times: a cancel does not set finished_at, and a retried
# invocation keeps the old one until it finishes again.
_LUA_DELETE_FINISHED = f"""
local prefix = KEYS[1]
local finished = {{{", ".join(f"['{status}']=true" for status in FINISHED_WORKFLOWS)}}}
local workflows = {{}}
local function workflow_needs_it(id)
  if workflows[id] == nil then
    local raw = redis.call('GET', prefix .. 'wf:' .. id)
    local ok, document = pcall(cjson.decode, raw or 'null')
    workflows[id] = raw and not (ok and finished[document.status])
  end
  return workflows[id]
end
local states = {{{", ".join(f"'{state.value}'" for state in FINISHED_STATES)}}}
local deleted = {{}}
for i = 2, #ARGV do
  local id = ARGV[i]
  local key = prefix .. 'inv:' .. id
  local fields = redis.call('HMGET', key, 'status', 'finished_at', 'updated_at', 'created_at',
                            'workflow_id', 'idempotency_key')
  local old = false
  for _, state in ipairs(states) do
    if fields[1] == '"' .. state .. '"' then old = true end
  end
  local last = 0
  for f = 2, 4 do last = math.max(last, tonumber(fields[f] or '') or 0) end
  old = old and last > 0 and last < tonumber(ARGV[1])
  if old then
    local workflow = cjson.decode(fields[5] or 'null')
    local idempotency_key = cjson.decode(fields[6] or 'null')
    if type(workflow) == 'string' and workflow_needs_it(workflow) then old = false end
    if type(idempotency_key) == 'string'
       and redis.call('GET', prefix .. 'idem:' .. idempotency_key) == id then old = false end
  end
  if old then
    for _, execution in ipairs(redis.call('LRANGE', prefix .. 'idx:exe:' .. id, 0, -1)) do
      redis.call('DEL', prefix .. 'exe:' .. execution)
    end
    redis.call('DEL', key, prefix .. 'idx:exe:' .. id, prefix .. 'ckpt:' .. id, prefix .. 'res:' .. id)
    redis.call('ZREM', prefix .. 'idx:inv:created', id)
    for _, state in ipairs({{{", ".join(f"'{state.value}'" for state in TaskState)}}}) do
      redis.call('SREM', prefix .. 'idx:inv:status:' .. state, id)
    end
    deleted[#deleted + 1] = id
  end
end
return deleted
"""

# Compares the raw document text: decoding it here would turn empty JSON arrays
# into objects. KEYS: document, ids, new status set, old status set, creation
# times. Only a new document gets a creation time: that of a workflow stored by an
# earlier version is unknown, and it must not look new after its next save.
_LUA_SAVE_WORKFLOW = """
if (redis.call('GET', KEYS[1]) or '') ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2])
redis.call('SADD', KEYS[2], ARGV[3])
redis.call('SREM', KEYS[4], ARGV[3])
redis.call('SADD', KEYS[3], ARGV[3])
if ARGV[1] == '' then redis.call('ZADD', KEYS[5], ARGV[4], ARGV[3]) end
return 1
"""

# Earlier versions left workflows in the set of an old status. Checks the status
# again, so a workflow that has just returned to it stays listed. KEYS: status set,
# document prefix. ARGV: status, then workflow ids.
_LUA_DROP_STALE_STATUS = """
for i = 2, #ARGV do
  local raw = redis.call('GET', KEYS[2] .. ':' .. ARGV[i])
  local ok, document = pcall(cjson.decode, raw or '{"status":""}')
  if ok and (document.status or 'running') ~= ARGV[1] then redis.call('SREM', KEYS[1], ARGV[i]) end
end
return 1
"""

# Workflow documents read, or stale set entries removed, per Redis call.
_WORKFLOW_BATCH = 200

# Hashes read per pipeline when listing records.
_READ_BATCH = 500

_LUA_LOCK_ACQUIRE = """
local lock_key = KEYS[1]
local fence_key = lock_key .. ':fence'
local ttl_ms = tonumber(ARGV[2])
local existing = redis.call('PTTL', lock_key)
if existing > 0 and redis.call('EXISTS', lock_key) == 1 then return nil end
local fence = redis.call('INCR', fence_key)
redis.call('PSETEX', lock_key, ttl_ms, ARGV[1] .. ':' .. tostring(fence))
return fence
"""

_LUA_LOCK_OP = """
local value = redis.call('GET', KEYS[1])
if not value or value ~= ARGV[1] then return 0 end
if ARGV[2] == 'release' then
  redis.call('DEL', KEYS[1])
  return 1
end
redis.call('PSETEX', KEYS[1], tonumber(ARGV[3]), ARGV[1])
return tonumber(ARGV[3])
"""

_LUA_COUNTER = """
local value = redis.call('INCRBY', KEYS[1], tonumber(ARGV[1]))
if redis.call('TTL', KEYS[1]) < 0 then
  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return value
"""

_LUA_SLIDING_WINDOW = """
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]))
local count = redis.call('ZCARD', KEYS[1]) + 1
local limit = tonumber(ARGV[5])
if limit > 0 and count > limit then return count end
redis.call('ZADD', KEYS[1], tonumber(ARGV[2]), ARGV[3])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
return count
"""

_LUA_TOKEN_BUCKET = """
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local tokens = tonumber(state[1])
local last = tonumber(state[2])
if tokens == nil then tokens = capacity end
if last == nil then last = now end
tokens = math.min(capacity, tokens + (now - last) * rate)
local allowed = 0
local wait = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  local needed = cost - tokens
  wait = rate > 0 and needed / rate or 0
end
redis.call('HMSET', KEYS[1], 'tokens', tokens, 'ts', now)
return {allowed, wait}
"""

# Members can have leases of different lengths; the key must outlive the longest.
_LUA_LEASE_SET_EXPIRE_FN = """
local function expire_with_last(key, now)
  local last = redis.call('ZRANGE', key, -1, -1, 'WITHSCORES')
  if last[2] then
    redis.call('EXPIRE', key, math.max(1, math.ceil(tonumber(last[2]) - now) + 1))
  end
end
"""

_LUA_LEASE_SET_RENEW = (
    _LUA_LEASE_SET_EXPIRE_FN
    + """
for i, key in ipairs(KEYS) do
  redis.call('ZADD', key, 'XX', tonumber(ARGV[2]), ARGV[i + 2])
  expire_with_last(key, tonumber(ARGV[1]))
end
return 1
"""
)

_LUA_LEASE_SET_ADD = _LUA_LEASE_SET_EXPIRE_FN + """
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[2]))
if redis.call('ZSCORE', KEYS[1], ARGV[1]) then return 0 end
if ARGV[4] and redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[4]) then return 0 end
redis.call('ZADD', KEYS[1], tonumber(ARGV[3]), ARGV[1])
expire_with_last(KEYS[1], tonumber(ARGV[2]))
return 1
"""


class _RedisBase:
    """Shared client lifecycle and helpers."""

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        *,
        prefix: str = "taskflow",
        client: Any | None = None,
        **client_kwargs: Any,
    ) -> None:
        self._url = url
        self._prefix = prefix
        self._client = client if client is not None else None
        self._client_kwargs = client_kwargs
        self._owns_client = client is None

    @property
    def client(self) -> Any:
        if self._client is None:
            self._client = _default_client(self._url, **self._client_kwargs)
        return self._client

    def key(self, *parts: str) -> str:
        return ":".join([self._prefix, *parts])

    async def connect(self) -> None:
        if self._client is None:
            self._client = _default_client(self._url, **self._client_kwargs)
        try:
            await self.client.ping()
        except Exception as exc:
            raise BackendUnavailableError(
                f"cannot reach Redis at {redact_url(self._url)}: {exc}"
            ) from exc
        try:
            await self.client.eval(_LUA_CHECK, 0)
        except Exception as exc:
            if "unknown command" in str(exc).lower():
                raise BackendUnavailableError(
                    "Redis Lua scripting is not available; the taskflow redis backend requires it"
                ) from exc
            raise BackendUnavailableError(f"Redis failed the Lua scripting check: {exc}") from exc

    async def close(self) -> None:
        if self._owns_client and self._client is not None:
            try:
                await self.client.aclose()
            except AttributeError:
                await self.client.close()
            self._client = None

    async def now(self) -> datetime:
        server_time = await self.client.time()
        return datetime.fromtimestamp(float(server_time[0]) + float(server_time[1]) / 1e6, tz=utcnow().tzinfo)

    async def _eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        return await self.client.eval(script, numkeys, *keys_and_args)

    async def health(self) -> dict[str, Any]:
        try:
            await self.client.ping()
            return {"healthy": True, "backend": "redis", "url": redact_url(self._url)}
        except Exception as exc:
            return {"healthy": False, "backend": "redis", "error": str(exc)}


# ====================================================================== #
# Queue
# ====================================================================== #
class RedisQueue(_RedisBase):
    """Distributed queue with priorities, delays, leases and Lua-atomic claims."""

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        *,
        prefix: str = "taskflow",
        default_lease_seconds: float = 300.0,
        client: Any | None = None,
        **client_kwargs: Any,
    ) -> None:
        super().__init__(url, prefix=prefix, client=client, **client_kwargs)
        self._lease = default_lease_seconds
        self._serializer = JSONSerializer(allow_all=True)
        self._recover_limit = 200
        self._next_priority_scan = 0.0

    def capabilities(self) -> QueueCapabilities:
        return QueueCapabilities(
            delayed_delivery=True,
            priority=True,
            fifo=True,
            visibility_timeout=True,
            acknowledgement=True,
            nack_requeue=True,
            transactions=False,
            distributed=True,
            durable=True,
            at_least_once=True,
            at_most_once=False,
            queue_pause=True,
            purge=True,
            capacity_limits=False,
            fenced_claims=True,
        )

    # -- helpers ----------------------------------------------------------
    def _ready_key(self, queue: str, priority: int | str) -> str:
        return self.key("q", queue, "ready", str(priority))

    def _priorities_key(self, queue: str) -> str:
        return self.key("q", queue, "priorities")

    async def _push_ready(self, queue: str, priority: int, raw: str) -> None:
        """Push a ready message and index its priority in one transaction."""
        pipe = self.client.pipeline(transaction=True)
        pipe.zadd(self._priorities_key(queue), {str(priority): priority})
        pipe.lpush(self._ready_key(queue, priority), raw)
        await pipe.execute()

    def _delayed_key(self, queue: str) -> str:
        return self.key("q", queue, "delayed")

    def _processing_key(self, queue: str) -> str:
        return self.key("q", queue, "processing")

    def _deliveries_key(self, queue: str) -> str:
        return self.key("q", queue, "deliveries")

    def _claims_key(self, queue: str) -> str:
        return self.key("q", queue, "claims")

    def _paused_key(self, queue: str) -> str:
        return self.key("q", queue, "paused")

    @staticmethod
    def _encode_message(message: TaskMessage) -> str:
        return json.dumps(
            {
                "id": message.id,
                "invocation_id": message.invocation_id,
                "task_name": message.task_name,
                "queue": message.queue,
                "priority": message.priority,
                "attempt": message.attempt,
                "payload": base64.b64encode(message.payload).decode("ascii"),
                "format": message.format,
                "headers": message.headers,
                "ready_at": message.ready_at.isoformat() if message.ready_at else None,
                "created_at": message.created_at.isoformat() if message.created_at else None,
                "delivery_count": message.delivery_count,
            },
            separators=(",", ":"),
        )

    @staticmethod
    def _decode_message(raw: str) -> TaskMessage:
        data = json.loads(raw)
        ready_at = data.get("ready_at")
        created_at = data.get("created_at")
        return TaskMessage(
            id=data["id"],
            invocation_id=data["invocation_id"],
            task_name=data["task_name"],
            queue=data["queue"],
            priority=int(data.get("priority", 0)),
            attempt=int(data.get("attempt", 0)),
            payload=base64.b64decode(data.get("payload", "")),
            format=data.get("format", "json"),
            headers=dict(data.get("headers", {})),
            ready_at=datetime.fromisoformat(ready_at) if ready_at else None,
            created_at=datetime.fromisoformat(created_at) if created_at else None,
            delivery_count=int(data.get("delivery_count", 0)),
        )

    # -- lifecycle ----------------------------------------------------------
    async def enqueue(self, message: TaskMessage) -> None:
        if message.created_at is None:
            message.created_at = utcnow()
        raw = self._encode_message(message)
        queue = message.queue
        await self.client.sadd(self.key("queues"), queue)
        ready_at = to_utc(message.ready_at) if message.ready_at else None
        paused = await self.client.get(self._paused_key(queue))
        if paused:
            # still accept but route through delayed so nothing is lost
            await self.client.zadd(self._delayed_key(queue), {raw: (ready_at or utcnow()).timestamp()})
            return
        if ready_at is not None and ready_at > utcnow():
            await self.client.zadd(self._delayed_key(queue), {raw: ready_at.timestamp()})
        else:
            await self._push_ready(queue, message.priority, raw)

    async def dequeue(
        self,
        *,
        queues: list[str] | tuple[str, ...],
        timeout: float | None = None,
        lease_seconds: float = 300.0,
    ) -> ClaimedMessage | None:
        deadline = asyncio.get_running_loop().time() + timeout if timeout is not None else None
        while True:
            claimed = await self._try_claim(queues, lease_seconds)
            if claimed is not None:
                return claimed
            if deadline is None:
                await asyncio.sleep(0.05)
                continue
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return None
            await asyncio.sleep(min(0.05, remaining))

    async def _try_claim(
        self, queues: list[str] | tuple[str, ...], lease_seconds: float
    ) -> ClaimedMessage | None:
        await self._index_unlisted_priorities()
        now = await self.now()
        for queue in queues:
            if await self.client.get(self._paused_key(queue)):
                continue
            await self._eval(
                _LUA_PROMOTE,
                3,
                self._delayed_key(queue),
                self.key("q", queue, "ready"),
                self._priorities_key(queue),
                now.timestamp(),
                self._recover_limit,
            )
            result = await self._eval(
                _LUA_CLAIM,
                5,
                self._processing_key(queue),
                self.key("q", queue, "ready"),
                self._priorities_key(queue),
                self._deliveries_key(queue),
                self._claims_key(queue),
                now.timestamp(),
                lease_seconds,
            )
            if result:
                message = self._decode_message(result[0])
                # Recovery requeues the same payload, so the counter hash is
                # authoritative for the delivery count.
                message.delivery_count = int(result[2])
                lease = LeaseInfo(
                    token=new_token(),
                    expires_at=now + timedelta(seconds=lease_seconds),
                    fence=int(result[1]),
                )
                return ClaimedMessage(message=message, lease=lease)
        return None

    async def _priorities(self, queue: str) -> list[int]:
        """Priorities that may have ready messages, highest first."""
        await self._index_unlisted_priorities()
        return [int(p) for p in await self.client.zrevrange(self._priorities_key(queue), 0, -1)]

    async def _index_unlisted_priorities(self, *, force: bool = False) -> None:
        """Index ready lists created by versions that do not maintain the index.

        At most one client per ``_PRIORITY_SCAN_INTERVAL`` walks the keyspace, on
        behalf of every queue and instance; claims otherwise never scan.
        """
        if not force:
            if time.monotonic() < self._next_priority_scan:
                return
            interval = _PRIORITY_SCAN_INTERVAL
            # Set before awaiting, so concurrent claims do not queue up here.
            self._next_priority_scan = time.monotonic() + interval
            won = await self.client.set(
                self.key("priority-scan"), "1", nx=True, px=max(1, int(interval * 1000))
            )
            if not won:
                # Someone else scanned; look again soon in case they go away.
                self._next_priority_scan = time.monotonic() + interval / 10
                return
        queue_prefix = self.key("q", "")
        cursor = 0
        while True:
            cursor, keys = await self.client.scan(
                cursor=cursor, match=self._ready_key("*", "*"), count=1000
            )
            for key in keys:
                queue, _, label = key.removeprefix(queue_prefix).rpartition(":ready:")
                try:
                    priority = int(label)
                except ValueError:
                    continue
                await self.client.zadd(self._priorities_key(queue), {label: priority})
            if cursor == 0:
                return

    async def renew_lease(self, claimed: ClaimedMessage, *, lease_seconds: float) -> datetime:
        new_expiry = await self.now() + timedelta(seconds=lease_seconds)
        message = claimed.message
        if not await self._eval_owned(
            _LUA_RENEW, message.queue, message.id, claimed, args=(new_expiry.timestamp(),)
        ):
            raise MessageNotFoundError(f"message {claimed.message.id} lease lost")
        return new_expiry

    async def _find_member(self, queue: str, message_id: str) -> str | None:
        """Locate the exact raw member string for a message on the processing zset."""
        members = await self.client.zrange(self._processing_key(queue), 0, -1)
        for raw in members:
            try:
                if json.loads(raw).get("id") == message_id:
                    return raw
            except (ValueError, TypeError):
                continue
        return None

    async def acknowledge(
        self, message_id: str, *, queue: str, claim: ClaimedMessage | None = None
    ) -> None:
        if not await self._eval_owned(_LUA_ACK, queue, message_id, claim):
            raise MessageNotFoundError(f"message {message_id} is not in flight for this claim")

    async def _eval_owned(
        self,
        script: str,
        queue: str,
        message_id: str,
        claim: ClaimedMessage | None,
        *,
        keys: tuple[str, ...] = (),
        args: tuple[Any, ...] = (),
        member: str | None = None,
    ) -> bool:
        """Run a script built on ``_LUA_OWNED_FN``; False when it refused."""
        member = member or await self._find_member(queue, message_id)
        if member is None:
            return False
        done = await self._eval(
            script,
            3 + len(keys),
            self._processing_key(queue),
            self._deliveries_key(queue),
            self._claims_key(queue),
            *keys,
            member,
            message_id,
            str(claim.lease.fence) if claim is not None else "",
            str(claim.message.delivery_count) if claim is not None else "",
            *args,
        )
        return bool(int(done or 0))

    async def reject(
        self,
        message_id: str,
        *,
        queue: str,
        requeue: bool = False,
        delay: float | None = None,
        claim: ClaimedMessage | None = None,
    ) -> None:
        member = await self._find_member(queue, message_id)
        rejected = False
        if member is not None:
            target, value = "drop", ""
            if requeue and delay:
                target = "delayed"
                value = str((utcnow() + timedelta(seconds=delay)).timestamp())
            elif requeue:
                target, value = "ready", str(self._decode_message(member).priority)
            rejected = await self._eval_owned(
                _LUA_REJECT,
                queue,
                message_id,
                claim,
                keys=(
                    self._delayed_key(queue),
                    self.key("q", queue, "ready"),
                    self._priorities_key(queue),
                ),
                args=(target, value),
                member=member,
            )
        if not rejected:
            raise MessageNotFoundError(f"message {message_id} is not in flight for this claim")

    async def recover_expired(self) -> int:
        """Recover expired leases on every queue seen by this deployment."""
        recovered = 0
        for queue in await self.known_queues():
            recovered += await self.recover_queue(queue)
        return recovered

    async def known_queues(self) -> list[str]:
        return list(await self.client.smembers(self.key("queues")))

    async def recover_queue(self, queue: str) -> int:
        now = await self.now()
        result = await self._eval(
            _LUA_RECOVER,
            3,
            self._processing_key(queue),
            self.key("q", queue, "ready"),
            self._priorities_key(queue),
            now.timestamp(),
            self._recover_limit,
        )
        return int(result or 0)

    async def purge(self, queue: str) -> int:
        count = 0
        count += await self.client.zcard(self._delayed_key(queue))
        count += await self.client.zcard(self._processing_key(queue))
        await self._index_unlisted_priorities(force=True)
        for priority in await self._priorities(queue):
            count += await self.client.llen(self._ready_key(queue, priority))
            await self.client.delete(self._ready_key(queue, priority))
        await self.client.delete(self._delayed_key(queue))
        await self.client.delete(self._processing_key(queue), self._claims_key(queue))
        return count

    async def pause(self, queue: str) -> None:
        await self.client.set(self._paused_key(queue), "1")

    async def resume(self, queue: str) -> None:
        await self.client.delete(self._paused_key(queue))

    async def stats(self, queue: str) -> QueueStats:
        await self._index_unlisted_priorities()
        ready, delayed, in_flight, paused = await self._eval(
            _LUA_STATS,
            5,
            self.key("q", queue, "ready"),
            self._priorities_key(queue),
            self._delayed_key(queue),
            self._processing_key(queue),
            self._paused_key(queue),
        )
        return QueueStats(
            name=queue,
            ready=int(ready),
            delayed=int(delayed),
            in_flight=int(in_flight),
            paused=bool(paused),
        )

    async def depths(self, queues: list[str] | tuple[str, ...]) -> dict[str, int]:
        out: dict[str, int] = {}
        for queue in queues:
            stats = await self.stats(queue)
            out[queue] = stats.ready + stats.delayed + stats.in_flight
        return out


# ====================================================================== #
# Persistence
# ====================================================================== #
class RedisPersistence(_RedisBase):
    """Hash-based durable records with secondary indexes.

    Rich multi-filter admin queries are intentionally limited (Redis is not a
    query engine); use PostgreSQL persistence when full admin filtering is a
    requirement. Status filters and id/correlation lookups are indexed.
    """

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        *,
        prefix: str = "taskflow",
        client: Any | None = None,
        **client_kwargs: Any,
    ) -> None:
        super().__init__(url, prefix=prefix, client=client, **client_kwargs)
        self._serializer = JSONSerializer(allow_all=True)
        self._recovery_cursor = 0
        self._retention_needed: set[str] | None = None

    def capabilities(self) -> PersistenceCapabilities:
        return PersistenceCapabilities(
            transactions=False,
            atomic_claim=True,
            outbox=True,
            migrations=False,
            durable=True,
            distributed=True,
            json_queries=False,
            dead_letter=True,
            idempotency=True,
            fenced_transitions=True,
            transition_effects=True,
            retention=True,
        )

    # -- helpers ----------------------------------------------------------
    def _inv_key(self, invocation_id: str) -> str:
        return self.key("inv", invocation_id)

    async def _hset_json(self, key: str, mapping: dict[str, Any]) -> None:
        encoded = {k: json.dumps(v, default=str) for k, v in mapping.items()}
        await self.client.hset(key, mapping=encoded)

    @staticmethod
    def _hget_json(mapping: dict[str, Any], key: str, default: Any = None) -> Any:
        raw = mapping.get(key)
        if raw is None:
            return default
        return json.loads(raw)

    def _encode_record(self, mapping: dict[str, Any]) -> dict[str, str]:
        """Encode an invocation or schedule hash, adding ``args_typed``/``kwargs_typed``.

        ``args`` and ``kwargs`` stay plain JSON, the only form older versions
        read and write. The typed copy next to them keeps datetimes, tuples,
        bytes and the like, as ``["<digest of the plain field>",<tagged JSON>]``.
        """
        encoded = {k: json.dumps(v, default=str) for k, v in mapping.items()}
        for name in ("args", "kwargs"):
            encoded[f"{name}_typed"] = self._typed_copy(mapping[name], encoded[name])
        return encoded

    def _typed_copy(self, value: Any, plain: str) -> str:
        try:
            typed = self._serializer.serialize(value).decode("utf-8")
        except (SerializationError, ValueError):
            return "null"  # no typed form (e.g. for a custom task serializer)
        # The second check is for plain user data that looks like a type tag.
        if '"__tf":' not in typed or json.loads(typed) == json.loads(plain):
            return "null"
        return f'["{_digest(plain)}",{typed}]'

    def _decode_arguments(self, mapping: dict[str, str], name: str, default: Any) -> Any:
        """Read ``args`` or ``kwargs``, typed if the copy belongs to the plain field.

        An older version that changes the arguments rewrites the plain field
        only; the digest then differs and the plain field wins.
        """
        plain = mapping.get(name)
        typed = mapping.get(f"{name}_typed")
        if plain is not None and typed is not None:
            prefix = f'["{_digest(plain)}",'
            if typed.startswith(prefix):
                return self._serializer.deserialize_arguments(typed[len(prefix) : -1], type(default))
        return self._hget_json(mapping, name, default)

    async def _read_hashes(
        self, keys: Sequence[str], fields: Sequence[str] = ()
    ) -> list[dict[str, str]]:
        """The hash at each key, or only its *fields*; empty for a missing one."""
        hashes: list[dict[str, str]] = []
        for start in range(0, len(keys), _READ_BATCH):
            pipe = self.client.pipeline(transaction=False)
            for key in keys[start : start + _READ_BATCH]:
                if fields:
                    pipe.hmget(key, *fields)
                else:
                    pipe.hgetall(key)
            replies = await pipe.execute()
            if fields:
                replies = [
                    {f: v for f, v in zip(fields, values, strict=True) if v is not None}
                    for values in replies
                ]
            hashes += replies
        return hashes

    # -- invocations --------------------------------------------------------
    @staticmethod
    def _invocation_mapping(invocation: TaskInvocation) -> dict[str, Any]:
        return {
            "id": invocation.id,
            "task_name": invocation.task_name,
            "args": list(invocation.args),
            "kwargs": invocation.kwargs,
            "queue": invocation.queue,
            "priority": invocation.priority,
            "status": invocation.status.value,
            "created_at": invocation.created_at.timestamp() if invocation.created_at else utcnow().timestamp(),
            "scheduled_at": invocation.scheduled_at.timestamp() if invocation.scheduled_at else None,
            "started_at": invocation.started_at.timestamp() if invocation.started_at else None,
            "finished_at": invocation.finished_at.timestamp() if invocation.finished_at else None,
            "attempts": invocation.attempts,
            "max_attempts": invocation.max_attempts,
            "timeout": invocation.timeout,
            "worker_id": invocation.worker_id,
            "correlation_id": invocation.correlation_id,
            "idempotency_key": invocation.idempotency_key,
            "tenant": invocation.tenant,
            "tags": list(invocation.tags),
            "headers": invocation.headers,
            "workflow_id": invocation.workflow_id,
            "parent_task_id": invocation.parent_task_id,
            "schedule_id": invocation.schedule_id,
            "scheduled_fire_time": (
                invocation.scheduled_fire_time.timestamp() if invocation.scheduled_fire_time else None
            ),
            "next_retry_at": invocation.next_retry_at.timestamp() if invocation.next_retry_at else None,
            "last_error": invocation.last_error,
            "result_id": invocation.result_id,
        }

    async def save_invocation(
        self, invocation: TaskInvocation, *, dispatch: TaskMessage | None = None
    ) -> None:
        from taskflow.dispatcher.dispatcher import message_to_json

        pipe = self.client.pipeline(transaction=True)
        self._add_invocation(pipe, invocation)
        if dispatch is not None:
            pipe.rpush(self.key("outbox"), message_to_json(dispatch))
        await pipe.execute()

    def _add_invocation(self, pipe: Any, invocation: TaskInvocation) -> None:
        mapping = self._invocation_mapping(invocation)
        pipe.hset(self._inv_key(invocation.id), mapping=self._encode_record(mapping))
        pipe.zadd(self.key("idx", "inv", "created"), {invocation.id: mapping["created_at"]})
        pipe.sadd(self.key("idx", "inv", "status", invocation.status.value), invocation.id)

    async def get_invocation(self, invocation_id: str) -> TaskInvocation | None:
        mapping = await self.client.hgetall(self._inv_key(invocation_id))
        if not mapping:
            return None
        return self._to_invocation(mapping)

    def _to_invocation(self, mapping: dict[str, str]) -> TaskInvocation:
        def num(key: str) -> float | None:
            value = _loads(mapping.get(key))
            return float(value) if isinstance(value, (int, float)) else None

        def text(key: str) -> str | None:
            value = _loads(mapping.get(key))
            if value is None or value == "":
                return None
            return str(value)

        def intval(key: str, default: int) -> int:
            value = _loads(mapping.get(key))
            return int(value) if isinstance(value, (int, float)) else default

        timeout_value = num("timeout")
        return TaskInvocation(
            id=str(_loads(mapping.get("id"))),
            task_name=str(_loads(mapping.get("task_name"))),
            args=tuple(self._decode_arguments(mapping, "args", [])),
            kwargs=self._decode_arguments(mapping, "kwargs", {}),
            queue=str(_loads(mapping.get("queue"))),
            priority=intval("priority", 0),
            status=TaskState(str(_loads(mapping["status"]))),
            created_at=_ts_or_none(num("created_at")),
            scheduled_at=_ts_or_none(num("scheduled_at")),
            started_at=_ts_or_none(num("started_at")),
            finished_at=_ts_or_none(num("finished_at")),
            attempts=intval("attempts", 0),
            max_attempts=intval("max_attempts", 1),
            timeout=timeout_value,
            worker_id=text("worker_id"),
            correlation_id=text("correlation_id"),
            idempotency_key=text("idempotency_key"),
            tenant=text("tenant"),
            tags=tuple(self._hget_json(mapping, "tags", [])),
            headers=self._hget_json(mapping, "headers", {}),
            workflow_id=text("workflow_id"),
            parent_task_id=text("parent_task_id"),
            schedule_id=text("schedule_id"),
            scheduled_fire_time=_ts_or_none(num("scheduled_fire_time")),
            next_retry_at=_ts_or_none(num("next_retry_at")),
            last_error=text("last_error"),
            result_id=text("result_id"),
            updated_at=utcnow(),
        )

    async def transition_invocation(
        self,
        invocation_id: str,
        *,
        to_status: TaskState,
        expected_from: frozenset[TaskState],
        worker_id: str | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        attempts: int | None = None,
        next_retry_at: datetime | None = None,
        last_error: str | None = None,
        result_id: str | None = None,
        owner: ExecutionClaim | None = None,
        headers: dict[str, str] | None = None,
        scheduled_at: datetime | None = None,
        dispatch: TaskMessage | None = None,
        dead_letter: DeadLetterRecord | None = None,
    ) -> TaskInvocation | None:
        from taskflow.dispatcher.dispatcher import message_to_json

        updates: dict[str, Any] = {"status": to_status.value}
        if worker_id is not None:
            updates["worker_id"] = worker_id
        if started_at is not None:
            updates["started_at"] = started_at.timestamp()
        if finished_at is not None:
            updates["finished_at"] = finished_at.timestamp()
        if attempts is not None:
            updates["attempts"] = attempts
        if next_retry_at is not None:
            updates["next_retry_at"] = next_retry_at.timestamp()
        if last_error is not None:
            updates["last_error"] = last_error
        if result_id is not None:
            updates["result_id"] = result_id
        if headers is not None:
            updates["headers"] = headers
        if scheduled_at is not None:
            updates["scheduled_at"] = scheduled_at.timestamp()
        keys = [self._inv_key(invocation_id), self.key("idx", "inv", "status")]
        args = [
            utcnow().timestamp(),
            json.dumps(updates),
            invocation_id,
            # hash values are JSON-encoded; expected states must match exactly
            *[json.dumps(state.value) for state in expected_from],
        ]
        script = _LUA_CAS if owner is None else _LUA_CAS_OWNED
        if owner is not None:
            keys.append(self.key("exe", owner.execution_id))
        if dispatch is not None or dead_letter is not None:
            script = _LUA_CAS_EFFECTS if owner is None else _LUA_CAS_OWNED_EFFECTS
            effects: dict[str, Any] = {}
            dead_letter_id = ""
            if dispatch is not None:
                effects["dispatch"] = message_to_json(dispatch)
            if dead_letter is not None:
                dead_letter_id = effects["dead_letter_id"] = dead_letter.id
                effects["dead_letter"] = {
                    field: json.dumps(value, default=str)
                    for field, value in self._dead_letter_mapping(dead_letter).items()
                }
            keys += [
                self.key("outbox"),
                self.key("dlq", dead_letter_id),
                self.key("dlq", "all"),
            ]
            args.append(json.dumps(effects))
        if owner is not None:
            args.append(json.dumps(owner.fence))
        result = await self._eval(script, len(keys), *keys, *args)
        if not int(result or 0):
            return None
        return await self.get_invocation(invocation_id)

    async def update_invocation_fields(self, invocation_id: str, fields: dict[str, Any]) -> None:
        allowed = {"last_error", "worker_id", "result_id"}
        updates = {k: v for k, v in fields.items() if k in allowed}
        if not updates:
            return
        await self.client.hset(
            self._inv_key(invocation_id), mapping={k: json.dumps(v, default=str) for k, v in updates.items()}
        )

    async def list_invocations(
        self, filter: InvocationFilter, *, limit: int = 50, offset: int = 0
    ) -> Page:
        states = (filter.status,) if filter.status is not None else filter.statuses
        created = self.key("idx", "inv", "created")
        if states:
            sets = [self.key("idx", "inv", "status", state.value) for state in states]
            ids = list(await self.client.sunion(sets))
        else:
            ids = list(await self.client.zrange(created, 0, -1))
        # newest first
        pairs = await self.client.zmscore(created, ids) if ids else []
        ordered = sorted(zip(ids, pairs), key=lambda pair: pair[1] if pair[1] is not None else 0, reverse=True)
        ids = [invocation_id for invocation_id, _score in ordered]
        fields = _filter_fields(filter)
        if fields:
            # Only what the filter compares; whole records are read for the page.
            candidates = await self._read_hashes([self._inv_key(i) for i in ids], fields)
            ids = [
                invocation_id
                for invocation_id, mapping in zip(ids, candidates, strict=True)
                if "status" in mapping and _matches_filter(self._to_invocation(mapping), filter)
            ]
        page = await self._read_hashes([self._inv_key(i) for i in ids[offset : offset + limit]])
        items = [self._to_invocation(mapping) for mapping in page if mapping]
        # A record may have changed since it was matched.
        items = [invocation for invocation in items if _matches_filter(invocation, filter)]
        return Page(items=items, total=len(ids), offset=offset, limit=limit)

    async def count_by_status(self, statuses: list[TaskState] | tuple[TaskState, ...]) -> dict[str, int]:
        counts: dict[str, int] = {}
        for state in statuses:
            counts[state.value] = int(await self.client.scard(self.key("idx", "inv", "status", state.value)))
        return counts

    async def insert_idempotent_invocation(
        self, invocation: TaskInvocation, *, key: str, expires_at: datetime
    ) -> TaskInvocation | None:
        ttl_ms = max(1000, int((to_utc(expires_at) - utcnow()).total_seconds() * 1000))
        mapping = self._invocation_mapping(invocation)
        fields = [part for field in self._encode_record(mapping).items() for part in field]
        existing_id = await self._eval(
            _LUA_RESERVE_IDEMPOTENT,
            4,
            self.key("idem", key),
            self.key("inv"),
            self.key("idx", "inv", "created"),
            self.key("idx", "inv", "status", invocation.status.value),
            invocation.id,
            ttl_ms,
            mapping["created_at"],
            *fields,
        )
        return await self.get_invocation(existing_id) if existing_id else None

    async def get_idempotent_invocation(self, key: str) -> TaskInvocation | None:
        existing_id = await self.client.get(self.key("idem", key))
        if not existing_id:
            return None
        return await self.get_invocation(existing_id)

    # -- executions ----------------------------------------------------------
    async def claim_invocation(self, execution: ExecutionRecord) -> TaskInvocation | None:
        claimed = await self._store_execution(
            _LUA_CLAIM_INVOCATION,
            execution,
            self._inv_key(execution.invocation_id),
            self.key("idx", "inv", "status"),
        )
        return await self.get_invocation(execution.invocation_id) if claimed else None

    async def start_execution(self, record: ExecutionRecord) -> None:
        await self._store_execution(_LUA_START_EXECUTION, record)

    async def _store_execution(self, script: str, record: ExecutionRecord, *keys: str) -> bool:
        mapping = {
            "id": record.id,
            "invocation_id": record.invocation_id,
            "attempt": record.attempt,
            "status": record.status.value,
            "worker_id": record.worker_id,
            "started_at": record.started_at.timestamp() if record.started_at else None,
            "finished_at": record.finished_at.timestamp() if record.finished_at else None,
            "duration": record.duration,
            "result_ref": record.result_ref,
            "error": record.error,
            "exc_type": record.exc_type,
            "traceback": record.traceback,
            "fence": record.fence,
            "lease_expires": record.lease_expires_at.timestamp() if record.lease_expires_at else None,
        }
        fields = [part for k, v in mapping.items() for part in (k, json.dumps(v, default=str))]
        stored = await self._eval(
            script,
            2 + len(keys),
            self.key("exe", record.id),
            self.key("idx", "exe", record.invocation_id),
            *keys,
            self.key("exe", ""),
            record.id,
            json.dumps((await self.now()).timestamp()),
            *fields,
        )
        return bool(int(stored or 0))

    async def complete_execution(
        self,
        execution_id: str,
        *,
        fence: int,
        status: ExecutionStatus,
        error: str | None = None,
        exc_type: str | None = None,
        traceback: str | None = None,
        duration: float | None = None,
        result_ref: str | None = None,
        finished_at: datetime | None = None,
    ) -> bool:
        key = self.key("exe", execution_id)
        current_fence = await self.client.hget(key, "fence")
        if current_fence is None or int(current_fence) != fence:
            return False
        await self.client.hset(
            key,
            mapping={
                "status": json.dumps(status.value),
                "error": json.dumps(error),
                "exc_type": json.dumps(exc_type),
                "traceback": json.dumps(traceback),
                "duration": json.dumps(duration),
                "result_ref": json.dumps(result_ref),
                "finished_at": json.dumps((finished_at or utcnow()).timestamp()),
            },
        )
        return True

    async def renew_execution_lease(
        self, execution_id: str, *, fence: int, lease_seconds: float
    ) -> bool:
        expires = (await self.now()).timestamp() + lease_seconds
        key = self.key("exe", execution_id)
        return bool(
            await self._eval(_LUA_RENEW_EXECUTION, 1, key, json.dumps(fence), json.dumps(expires))
        )

    async def get_execution_history(
        self, invocation_id: str, *, limit: int = 50, offset: int = 0
    ) -> Page:
        ids = list(await self.client.lrange(self.key("idx", "exe", invocation_id), 0, -1))
        records: list[ExecutionRecord] = []
        for exec_id in ids:
            mapping = await self.client.hgetall(self.key("exe", exec_id))
            if mapping:
                records.append(self._to_execution(mapping))
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    def _to_execution(self, mapping: dict[str, str]) -> ExecutionRecord:
        def num(key: str) -> float | None:
            value = _loads(mapping.get(key))
            return float(value) if isinstance(value, (int, float)) else None

        def text(key: str) -> str | None:
            value = _loads(mapping.get(key))
            return str(value) if value not in (None, "") else None

        def intval(key: str, default: int = 0) -> int:
            value = _loads(mapping.get(key))
            return int(value) if isinstance(value, (int, float)) else default

        started = num("started_at")
        finished = num("finished_at")
        lease = num("lease_expires")
        return ExecutionRecord(
            id=text("id") or "",
            invocation_id=text("invocation_id") or "",
            attempt=intval("attempt"),
            status=ExecutionStatus(str(_loads(mapping.get("status")))),
            worker_id=text("worker_id"),
            started_at=from_epoch(started) if started else None,
            finished_at=from_epoch(finished) if finished else None,
            duration=num("duration"),
            result_ref=text("result_ref"),
            error=text("error"),
            exc_type=text("exc_type"),
            traceback=text("traceback"),
            fence=intval("fence"),
            lease_expires_at=from_epoch(lease) if lease else None,
        )

    async def requeue_expired_claims(
        self, *, now: datetime, lease_seconds: float
    ) -> list[ExecutionRecord]:
        lost: list[ExecutionRecord] = []
        for key in await self._expired_executions(to_utc(now).timestamp()):
            mapping = await self.client.hgetall(key)
            if not mapping:
                continue
            # Re-checked atomically: the owner may have renewed since the read.
            record = self._to_execution(mapping)
            expired = await self._eval(
                _LUA_EXPIRE_EXECUTION,
                3,
                self._inv_key(record.invocation_id),
                self.key("idx", "inv", "status"),
                key,
                now.timestamp(),
                json.dumps({"status": TaskState.QUEUED.value, "worker_id": None}),
                record.invocation_id,
                json.dumps(TaskState.CLAIMED.value),
                json.dumps(TaskState.RUNNING.value),
            )
            if not expired:
                continue
            record.status = ExecutionStatus.LOST
            record.finished_at = now
            lost.append(record)
        return lost

    async def _expired_executions(self, now: float) -> list[str]:
        """Keys of running executions whose lease has expired.

        Every unfinished invocation is looked up. An attempt can also be left
        running by a worker that died after its invocation had moved on. Nothing
        waits for those, so each call visits only the next part of the keyspace
        for them; reading every execution would cost more with each finished task.
        """
        unfinished = list(
            await self.client.sunion(
                [self.key("idx", "inv", "status", state.value) for state in _RECOVERY_STATES]
            )
        )
        expired: dict[str, None] = {}  # ordered, without duplicates
        for start in range(0, len(unfinished), _RECOVERY_BATCH):
            pipe = self.client.pipeline(transaction=False)
            for invocation_id in unfinished[start : start + _RECOVERY_BATCH]:
                pipe.lrange(self.key("idx", "exe", invocation_id), 0, -1)
            keys = [self.key("exe", i) for ids in await pipe.execute() for i in ids]
            expired.update(dict.fromkeys(await self._filter_expired(keys, now)))
        self._recovery_cursor, keys = await self.client.scan(
            cursor=self._recovery_cursor, match=self.key("exe", "*"), count=_RECOVERY_SCAN_COUNT
        )
        expired.update(dict.fromkeys(await self._filter_expired(keys, now)))
        return list(expired)

    async def _filter_expired(self, keys: list[str], now: float) -> list[str]:
        if not keys:
            return []
        pipe = self.client.pipeline(transaction=False)
        for key in keys:
            pipe.hmget(key, "status", "lease_expires")
        return [
            key
            for key, (status, lease) in zip(keys, await pipe.execute(), strict=True)
            if status == '"running"' and lease not in (None, "null") and float(lease) <= now
        ]

    # -- schedules ------------------------------------------------------------
    async def save_schedule(self, record: ScheduleRecord) -> None:
        await self._write_schedule(record)

    async def save_scheduled_invocation(
        self, invocation: TaskInvocation, schedule: ScheduleRecord
    ) -> None:
        await self._write_schedule(schedule, invocation)

    async def _write_schedule(
        self, record: ScheduleRecord, invocation: TaskInvocation | None = None
    ) -> None:
        key = self.key("sch", record.id)
        existing = await self.client.hget(key, "revision")
        if existing is not None and record.revision == int(json.loads(existing)):
            # Mutation without an explicit revision bump: bump for the caller.
            record.revision += 1
        mapping = self._schedule_mapping(record)
        # One transaction: a due entry must never disagree with the stored status,
        # or a concurrent resume could be dropped from the due set.
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(key, mapping=self._encode_record(mapping))
        if record.status is ScheduleStatus.ACTIVE and record.next_run_at is not None:
            pipe.zadd(self.key("sch", "due"), {record.id: record.next_run_at.timestamp()})
        else:
            pipe.zrem(self.key("sch", "due"), record.id)
        pipe.sadd(self.key("sch", "all"), record.id)
        if invocation is not None:
            self._add_invocation(pipe, invocation)
        await pipe.execute()

    async def compare_and_save_schedule(
        self, record: ScheduleRecord, *, expected_revision: int | None
    ) -> bool:
        mapping = self._schedule_mapping(record)
        if expected_revision is not None:
            mapping["revision"] = expected_revision + 1
            # The claim belongs to the engine that holds it.
            del mapping["locked_by"], mapping["lease_expires"]
        due = record.status is ScheduleStatus.ACTIVE and record.next_run_at is not None
        saved = await self._eval(
            _LUA_COMPARE_AND_SAVE_SCHEDULE,
            3,
            self.key("sch", record.id),
            self.key("sch", "due"),
            self.key("sch", "all"),
            "" if expected_revision is None else expected_revision,
            record.id,
            mapping["next_run_at"] if due else "",
            *(part for field in self._encode_record(mapping).items() for part in field),
        )
        if not int(saved or 0):
            return False
        record.revision = mapping["revision"]
        return True

    @staticmethod
    def _schedule_mapping(record: ScheduleRecord) -> dict[str, Any]:
        return {
            "id": record.id,
            "task_name": record.task_name,
            "args": list(record.args),
            "kwargs": record.kwargs,
            "trigger": record.trigger,
            "timezone": record.timezone,
            "status": record.status.value,
            "misfire_policy": record.misfire_policy,
            "queue": record.queue,
            "priority": record.priority,
            "max_runs": record.max_runs,
            "start_at": record.start_at.timestamp() if record.start_at else None,
            "end_at": record.end_at.timestamp() if record.end_at else None,
            "next_run_at": record.next_run_at.timestamp() if record.next_run_at else None,
            "last_run_at": record.last_run_at.timestamp() if record.last_run_at else None,
            "run_count": record.run_count,
            "locked_by": record.locked_by or "",
            "lease_expires": record.lease_expires_at.timestamp() if record.lease_expires_at else None,
            "created_at": record.created_at.timestamp() if record.created_at else utcnow().timestamp(),
            "correlation_id": record.correlation_id,
            "tags": list(record.tags),
            "description": record.description,
            "options": record.options or {},
            "revision": record.revision,
            "overlap_policy": record.overlap_policy,
            "tenant": record.tenant,
        }

    async def get_schedule(self, schedule_id: str) -> ScheduleRecord | None:
        mapping = await self.client.hgetall(self.key("sch", schedule_id))
        if not mapping:
            return None
        return self._to_schedule(mapping)

    def _to_schedule(self, mapping: dict[str, str]) -> ScheduleRecord:
        def num(key: str) -> float | None:
            raw = mapping.get(key)
            return _loads(raw) if raw not in (None, "", "null") else None

        def text(key: str) -> str | None:
            raw = mapping.get(key)
            value = _loads(raw) if raw not in (None, "", "null") else None
            return value if value else None

        def intval(key: str, default: int | None = None) -> int | None:
            raw = mapping.get(key)
            value = _loads(raw) if raw not in (None, "", "null") else None
            return int(value) if isinstance(value, (int, float)) else default

        next_run = num("next_run_at")
        last_run = num("last_run_at")
        lease = num("lease_expires")
        start = num("start_at")
        end = num("end_at")
        created = num("created_at")
        return ScheduleRecord(
            id=str(_loads(mapping.get("id"))),
            task_name=str(_loads(mapping.get("task_name"))),
            args=tuple(self._decode_arguments(mapping, "args", [])),
            kwargs=self._decode_arguments(mapping, "kwargs", {}),
            trigger=self._hget_json(mapping, "trigger", {}),
            timezone=str(_loads(mapping.get("timezone")) or "UTC"),
            status=ScheduleStatus(str(_loads(mapping.get("status")))),
            misfire_policy=str(_loads(mapping.get("misfire_policy")) or "fire_once"),
            queue=str(_loads(mapping.get("queue")) or "default"),
            priority=intval("priority", 0) or 0,
            max_runs=intval("max_runs"),
            start_at=from_epoch(start) if start else None,
            end_at=from_epoch(end) if end else None,
            next_run_at=from_epoch(next_run) if next_run is not None else None,
            last_run_at=from_epoch(last_run) if last_run else None,
            run_count=intval("run_count", 0) or 0,
            locked_by=text("locked_by"),
            lease_expires_at=from_epoch(lease) if lease else None,
            created_at=from_epoch(created) if created else None,
            correlation_id=text("correlation_id"),
            tags=tuple(self._hget_json(mapping, "tags", [])),
            description=text("description"),
            options=self._hget_json(mapping, "options", {}),
            revision=intval("revision", 0) or 0,
            overlap_policy=str(_loads(mapping.get("overlap_policy")) or "allow"),
            tenant=text("tenant"),
        )

    async def list_schedules(
        self, *, status: ScheduleStatus | None = None, limit: int = 100, offset: int = 0
    ) -> Page:
        ids = list(await self.client.smembers(self.key("sch", "all")))
        found: list[tuple[float, str]] = []
        keys = [self.key("sch", schedule_id) for schedule_id in ids]
        summaries = await self._read_hashes(keys, ("status", "next_run_at"))
        for key, summary in zip(keys, summaries, strict=True):
            if "status" not in summary:
                continue
            if status is not None and _loads(summary["status"]) != status.value:
                continue
            next_run = _loads(summary.get("next_run_at"))
            due = next_run if isinstance(next_run, (int, float)) else float("inf")
            found.append((due, key))
        found.sort(key=lambda entry: entry[0])
        page = await self._read_hashes([key for _due, key in found[offset : offset + limit]])
        records = [self._to_schedule(mapping) for mapping in page if mapping]
        return Page(items=records, total=len(found), offset=offset, limit=limit)

    async def update_schedule_status(self, schedule_id: str, status: ScheduleStatus) -> bool:
        result = await self._eval(
            _LUA_SCHEDULE_STATUS,
            2,
            self.key("sch", schedule_id),
            self.key("sch", "due"),
            status.value,
            schedule_id,
        )
        return bool(int(result or 0))

    async def delete_schedule(self, schedule_id: str) -> bool:
        key = self.key("sch", schedule_id)
        exists = await self.client.exists(key)
        if not exists:
            return False
        await self.client.delete(key)
        await self.client.zrem(self.key("sch", "due"), schedule_id)
        await self.client.srem(self.key("sch", "all"), schedule_id)
        return True

    async def claim_due_schedules(
        self, *, now: datetime, scheduler_id: str, lease_seconds: float, limit: int = 100
    ) -> list[ScheduleRecord]:
        budget = _CLAIM_SCAN_BUDGET
        while True:
            examined, claimed_ids = await self._eval(
                _LUA_CLAIM_SCHEDULES,
                2,
                self.key("sch", "due"),
                self.key("sch"),
                to_utc(now).timestamp(),
                scheduler_id,
                lease_seconds,
                limit,
                budget,
            )
            # Only unclaimable entries so far, and maybe more behind them: go on
            # in a new call so other clients get served in between. Each full
            # call takes its entries out of the due range, so this terminates.
            if claimed_ids or int(examined) < limit + budget:
                break
        claimed: list[ScheduleRecord] = []
        for schedule_id in claimed_ids:
            record = await self.get_schedule(schedule_id)
            if record is not None:
                record.locked_by = scheduler_id
                record.lease_expires_at = to_utc(now) + timedelta(seconds=lease_seconds)
                claimed.append(record)
        return claimed

    async def release_schedule_claim(
        self,
        schedule_id: str,
        *,
        scheduler_id: str,
        next_run_at: datetime,
        run_count: int,
        last_run_at: datetime,
        status: ScheduleStatus | None = None,
        expected_revision: int | None = None,
    ) -> bool:
        if next_run_at is None:
            # Event-driven schedules: clear the due time entirely.
            key = self.key("sch", schedule_id)
            exists = await self.client.exists(key)
            if not exists:
                return False
            pipe = self.client.pipeline(transaction=True)
            pipe.hset(
                key,
                mapping={
                    "locked_by": json.dumps(""),
                    "next_run_at": json.dumps(None),
                    "run_count": json.dumps(run_count),
                    "last_run_at": json.dumps(to_utc(last_run_at).timestamp()),
                    "updated_at": json.dumps(utcnow().timestamp()),
                },
            )
            pipe.hincrby(key, "revision", 1)
            pipe.zrem(self.key("sch", "due"), schedule_id)
            if status is not None:
                pipe.hset(key, "status", json.dumps(status.value))
            await pipe.execute()
            return True
        result = await self._eval(
            _LUA_RELEASE_SCHEDULE,
            3,
            self.key("sch", schedule_id),
            self.key("sch", "due"),
            schedule_id,
            scheduler_id,
            to_utc(next_run_at).timestamp(),
            run_count,
            to_utc(last_run_at).timestamp(),
            utcnow().timestamp(),
            status.value if status is not None else "",
            "" if expected_revision is None else expected_revision,
        )
        return bool(int(result or 0))

    # -- workers -----------------------------------------------------------------
    async def register_worker(self, record: WorkerRecord) -> None:
        mapping = {
            "id": record.id,
            "hostname": record.hostname,
            "pid": record.pid,
            "status": record.status,
            "concurrency": record.concurrency,
            "queues": list(record.queues),
            "version": record.version,
            "started_at": record.started_at.timestamp() if record.started_at else None,
            "last_heartbeat": record.last_heartbeat.timestamp() if record.last_heartbeat else None,
            "capabilities": record.capabilities,
        }
        await self._hset_json(self.key("worker", record.id), mapping)
        await self.client.sadd(self.key("workers"), record.id)

    async def deregister_worker(self, worker_id: str) -> None:
        await self.client.hset(self.key("worker", worker_id), "status", json.dumps("stopped"))

    async def heartbeat_worker(
        self, worker_id: str, *, at: datetime, status: str | None = None
    ) -> bool:
        exists = await self.client.exists(self.key("worker", worker_id))
        if not exists:
            return False
        updates: dict[str, str] = {"last_heartbeat": json.dumps(to_utc(at).timestamp())}
        if status is not None:
            updates["status"] = json.dumps(status)
        await self.client.hset(self.key("worker", worker_id), mapping=updates)
        return True

    async def list_workers(self, *, limit: int = 100, offset: int = 0) -> Page:
        ids = list(await self.client.smembers(self.key("workers")))
        records: list[WorkerRecord] = []
        for worker_id in ids:
            mapping = await self.client.hgetall(self.key("worker", worker_id))
            if mapping:
                records.append(self._to_worker(mapping))
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    def _to_worker(self, mapping: dict[str, str]) -> WorkerRecord:
        def num(key: str) -> float | None:
            value = _loads(mapping.get(key))
            return float(value) if isinstance(value, (int, float)) else None

        def text(key: str) -> str:
            value = _loads(mapping.get(key))
            return str(value) if value is not None else ""

        def intval(key: str, default: int) -> int:
            value = _loads(mapping.get(key))
            return int(value) if isinstance(value, (int, float)) else default

        started = num("started_at")
        heartbeat = num("last_heartbeat")
        return WorkerRecord(
            id=text("id"),
            hostname=text("hostname"),
            pid=intval("pid", 0),
            status=text("status") or "unknown",
            concurrency=intval("concurrency", 1),
            queues=tuple(self._hget_json(mapping, "queues", [])),
            version=text("version"),
            started_at=from_epoch(started) if started else None,
            last_heartbeat=from_epoch(heartbeat) if heartbeat else None,
            capabilities=self._hget_json(mapping, "capabilities", {}),
        )

    async def find_lost_workers(
        self, *, heartbeat_timeout: float, now: datetime
    ) -> list[WorkerRecord]:
        cutoff = to_utc(now).timestamp() - heartbeat_timeout
        lost: list[WorkerRecord] = []
        page = await self.list_workers(limit=1000)
        for worker in page.items:
            if worker.status not in ("running", "ready", "starting"):
                continue
            if worker.last_heartbeat is None or worker.last_heartbeat.timestamp() < cutoff:
                await self.client.hset(self.key("worker", worker.id), "status", json.dumps("lost"))
                worker.status = "lost"
                lost.append(worker)
        return lost

    # -- dead letters --------------------------------------------------------------
    @staticmethod
    def _dead_letter_mapping(record: DeadLetterRecord) -> dict[str, Any]:
        return {
            "id": record.id,
            "invocation_id": record.invocation_id,
            "task_name": record.task_name,
            "queue": record.queue,
            "error": record.error,
            "exc_type": record.exc_type,
            "attempts": record.attempts,
            "created_at": record.created_at.timestamp() if record.created_at else None,
            "resolved": record.resolved,
            "resolved_at": record.resolved_at.timestamp() if record.resolved_at else None,
            "classification": record.classification,
            "args": json.loads(record.args_json) if record.args_json else [],
            "kwargs": json.loads(record.kwargs_json) if record.kwargs_json else {},
            "archived": record.archived,
            "archived_at": record.archived_at.timestamp() if record.archived_at else None,
            "tenant": record.tenant,
        }

    async def save_dead_letter(self, record: DeadLetterRecord) -> None:
        await self._hset_json(self.key("dlq", record.id), self._dead_letter_mapping(record))
        await self.client.lpush(self.key("dlq", "all"), record.id)

    async def list_dead_letters(
        self, *, limit: int = 50, offset: int = 0, archived: bool | None = False
    ) -> Page:
        ids = list(await self.client.lrange(self.key("dlq", "all"), 0, -1))
        keys = [self.key("dlq", dlq_id) for dlq_id in ids]
        summaries = await self._read_hashes(keys, ("id", "archived"))
        keys = [
            key
            for key, summary in zip(keys, summaries, strict=True)
            if summary and (archived is None or bool(_loads(summary.get("archived"))) is archived)
        ]
        page = await self._read_hashes(keys[offset : offset + limit])
        records = [self._to_dead_letter(mapping) for mapping in page if mapping]
        return Page(items=records, total=len(keys), offset=offset, limit=limit)

    async def get_dead_letter(self, dead_letter_id: str) -> DeadLetterRecord | None:
        mapping = await self.client.hgetall(self.key("dlq", dead_letter_id))
        return self._to_dead_letter(mapping) if mapping else None

    async def archive_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        key = self.key("dlq", dead_letter_id)
        if not await self.client.exists(key):
            return False
        await self.client.hset(
            key,
            mapping={
                "archived": "true",
                "archived_at": json.dumps(to_utc(now).timestamp()),
            },
        )
        return True

    async def discard_dead_letter(self, dead_letter_id: str) -> bool:
        key = self.key("dlq", dead_letter_id)
        if not await self.client.exists(key):
            return False
        await self.client.delete(key)
        await self.client.lrem(self.key("dlq", "all"), 1, dead_letter_id)
        return True

    def _to_dead_letter(self, mapping: dict[str, str]) -> DeadLetterRecord:
        def num(key: str) -> float | None:
            value = _loads(mapping.get(key))
            return float(value) if isinstance(value, (int, float)) else None

        def intval(key: str) -> int:
            value = _loads(mapping.get(key))
            return int(value) if isinstance(value, (int, float)) else 0

        created = num("created_at")
        resolved_at = num("resolved_at")
        archived_at = num("archived_at")
        args = mapping.get("args")
        kwargs = mapping.get("kwargs")
        return DeadLetterRecord(
            id=str(_loads(mapping.get("id"))),
            invocation_id=str(_loads(mapping.get("invocation_id"))),
            task_name=str(_loads(mapping.get("task_name"))),
            queue=str(_loads(mapping.get("queue"))),
            error=str(_loads(mapping.get("error")) or ""),
            exc_type=str(_loads(mapping.get("exc_type")) or ""),
            attempts=intval("attempts"),
            created_at=from_epoch(created) if created else None,
            resolved=bool(_loads(mapping.get("resolved"))),
            resolved_at=from_epoch(resolved_at) if resolved_at else None,
            classification=str(_loads(mapping.get("classification")) or "exhausted"),
            args_json=json.dumps(self._hget_json(mapping, "args", [])) if args is not None else None,
            kwargs_json=(json.dumps(self._hget_json(mapping, "kwargs", {})) if kwargs is not None else None),
            archived=bool(_loads(mapping.get("archived"))),
            archived_at=from_epoch(archived_at) if archived_at else None,
            tenant=str(_loads(mapping.get("tenant"))) if _loads(mapping.get("tenant")) else None,
        )

    async def resolve_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        key = self.key("dlq", dead_letter_id)
        if not await self.client.exists(key):
            return False
        already = _loads(await self.client.hget(key, "resolved"))
        if already:
            return False
        await self.client.hset(
            key,
            mapping={"resolved": "true", "resolved_at": json.dumps(to_utc(now).timestamp())},
        )
        return True

    # -- audit log --------------------------------------------------------------------
    async def append_audit(self, record: AuditRecord) -> None:
        entry = {
            "id": record.id,
            "at": (record.at or utcnow()).timestamp(),
            "actor": record.actor,
            "action": record.action,
            "target_type": record.target_type,
            "target_id": record.target_id,
            "details": record.details or {},
            "tenant": record.tenant,
        }
        pipe = self.client.pipeline(transaction=True)
        pipe.rpush(self.key("audit"), json.dumps(entry, default=str))
        pipe.ltrim(self.key("audit"), -100_000, -1)  # bounded audit window
        await pipe.execute()

    async def list_audit(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        action: str | None = None,
        target_type: str | None = None,
        target_id: str | None = None,
        tenant: str | None = None,
    ) -> Page:
        raw = list(await self.client.lrange(self.key("audit"), 0, -1))
        records: list[AuditRecord] = []
        for item in raw:
            data = json.loads(item)
            if action is not None and data.get("action") != action:
                continue
            if target_type is not None and data.get("target_type") != target_type:
                continue
            if target_id is not None and data.get("target_id") != target_id:
                continue
            if tenant is not None and data.get("tenant") != tenant:
                continue
            records.append(
                AuditRecord(
                    id=data["id"],
                    at=_ts_or_none(data.get("at")),
                    actor=data.get("actor", "system"),
                    action=data.get("action", ""),
                    target_type=data.get("target_type", ""),
                    target_id=data.get("target_id", ""),
                    details=data.get("details", {}),
                    tenant=data.get("tenant"),
                )
            )
        records.reverse()  # newest first
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    # -- checkpoints ----------------------------------------------------------------------
    async def save_checkpoint(self, record: CheckpointRecord) -> None:
        mapping = {
            "invocation_id": record.invocation_id,
            "task_name": record.task_name,
            "version": record.version,
            "payload": json.loads(record.payload_json or "{}"),
            "updated_at": utcnow().timestamp(),
        }
        await self._hset_json(self.key("ckpt", record.invocation_id), mapping)

    async def get_checkpoint(self, invocation_id: str) -> CheckpointRecord | None:
        mapping = await self.client.hgetall(self.key("ckpt", invocation_id))
        if not mapping:
            return None
        return CheckpointRecord(
            invocation_id=str(_loads(mapping.get("invocation_id"))),
            task_name=str(_loads(mapping.get("task_name"))),
            version=int(_loads(mapping.get("version")) or 1),
            payload_json=json.dumps(self._hget_json(mapping, "payload", {})),
            updated_at=_ts_or_none(_loads(mapping.get("updated_at"))),
        )

    async def delete_checkpoint(self, invocation_id: str) -> bool:
        return bool(await self.client.delete(self.key("ckpt", invocation_id)))

    # -- application events -----------------------------------------------------------------
    async def append_event(self, record: EventRecord) -> None:
        mapping = {
            "id": record.id,
            "event_type": record.event_type,
            "payload": json.loads(record.payload_json or "{}"),
            "attributes": json.loads(record.attributes_json or "{}"),
            "occurred_at": record.occurred_at.timestamp() if record.occurred_at else utcnow().timestamp(),
            "source": record.source,
            "tenant": record.tenant,
            "version": record.version,
            "correlation_id": record.correlation_id,
            "dead_letter": record.dead_letter,
            "delivery_error": record.delivery_error,
        }
        occurred = mapping["occurred_at"]
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(self.key("evt", record.id), mapping={k: json.dumps(v, default=str) for k, v in mapping.items()})
        pipe.zadd(self.key("evt", "log"), {record.id: occurred})
        if record.dead_letter:
            pipe.zadd(self.key("evt", "dead"), {record.id: occurred})
        await pipe.execute()

    def _to_event(self, mapping: dict[str, str]) -> EventRecord:
        return EventRecord(
            id=str(_loads(mapping.get("id"))),
            event_type=str(_loads(mapping.get("event_type"))),
            payload_json=json.dumps(self._hget_json(mapping, "payload", {})),
            attributes_json=json.dumps(self._hget_json(mapping, "attributes", {})),
            occurred_at=_ts_or_none(_loads(mapping.get("occurred_at"))),
            source=str(_loads(mapping.get("source")) or "application"),
            tenant=str(_loads(mapping.get("tenant"))) if _loads(mapping.get("tenant")) else None,
            version=int(_loads(mapping.get("version")) or 1),
            correlation_id=str(_loads(mapping.get("correlation_id"))) if _loads(mapping.get("correlation_id")) else None,
            dead_letter=bool(_loads(mapping.get("dead_letter"))),
            delivery_error=str(_loads(mapping.get("delivery_error"))) if _loads(mapping.get("delivery_error")) else None,
        )

    async def get_event(self, event_id: str) -> EventRecord | None:
        mapping = await self.client.hgetall(self.key("evt", event_id))
        return self._to_event(mapping) if mapping else None

    async def list_events(
        self,
        *,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        dead_letter: bool | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Page:
        start: float | str = "-inf"
        end: float | str = "+inf"
        if since is not None:
            start = to_utc(since).timestamp()
        if until is not None:
            end = to_utc(until).timestamp()
        index_key = self.key("evt", "dead") if dead_letter else self.key("evt", "log")
        ids = list(await self.client.zrangebyscore(index_key, start, end))
        keys = [self.key("evt", event_id) for event_id in ids]
        if event_type is not None or dead_letter is not None:
            summaries = await self._read_hashes(keys, ("event_type", "dead_letter"))
            keys = [
                key
                for key, summary in zip(keys, summaries, strict=True)
                if summary
                and (event_type is None or _loads(summary.get("event_type")) == event_type)
                and (dead_letter is None or bool(_loads(summary.get("dead_letter"))) is dead_letter)
            ]
        page = await self._read_hashes(keys[offset : offset + limit])
        records = [self._to_event(mapping) for mapping in page if mapping]
        return Page(items=records, total=len(keys), offset=offset, limit=limit)

    async def mark_event_consumed(self, consumer: str, event_id: str) -> bool:
        added = await self.client.sadd(self.key("evt", event_id, "consumers"), consumer)
        return bool(added)

    async def list_event_consumers(self, event_id: str) -> list[str]:
        members = await self.client.smembers(self.key("evt", event_id, "consumers"))
        return sorted(str(m) for m in members)

    # -- workflows ---------------------------------------------------------------------
    async def save_workflow_state(
        self,
        workflow_id: str,
        document: dict[str, Any],
        *,
        expected_revision: int | None = None,
    ) -> bool:
        key = self.key("wf", workflow_id)
        status = document.get("status", "running")
        while True:
            raw = await self.client.get(key)
            stored = json.loads(raw) if raw else {}
            revision = int(stored.get("revision") or 0)
            if expected_revision is not None and (not raw or revision != expected_revision):
                return False
            saved = await self._eval(
                _LUA_SAVE_WORKFLOW,
                5,
                key,
                self.key("wf", "ids"),
                self.key("wf", "status", status),
                self.key("wf", "status", stored.get("status", status)),
                self.key("wf", "created"),
                raw or "",
                dump_workflow_document({**document, "revision": revision + 1}),
                workflow_id,
                utcnow().timestamp(),
            )
            if int(saved or 0):
                return True

    async def get_workflow_state(self, workflow_id: str) -> dict[str, Any] | None:
        raw = await self.client.get(self.key("wf", workflow_id))
        return load_workflow_document(raw) if raw else None

    async def list_workflows(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> Page:
        if status is None:
            ids = await self.client.smembers(self.key("wf", "ids"))
        else:
            ids = await self._workflow_ids_with_status(status)
        created = dict(await self.client.zrange(self.key("wf", "created"), 0, -1, withscores=True))
        # Workflows of earlier versions have no creation time and come last.
        ordered = sorted(ids, key=lambda i: (created.get(i, float("-inf")), i), reverse=True)
        raws = await self._workflow_texts(ordered[offset : offset + limit])
        items = [load_workflow_document(raw) for raw in raws if raw]
        return Page(items=items, total=len(ordered), offset=offset, limit=limit)

    async def _workflow_texts(self, ids: Sequence[str]) -> list[str | None]:
        texts: list[str | None] = []
        for start in range(0, len(ids), _WORKFLOW_BATCH):
            batch = ids[start : start + _WORKFLOW_BATCH]
            texts += await self.client.mget([self.key("wf", i) for i in batch])
        return texts

    async def _workflow_ids_with_status(self, status: str) -> list[str]:
        """Ids in the set of ``status``, without entries of an old status."""
        key = self.key("wf", "status", status)
        members = list(await self.client.smembers(key))
        current: list[str] = []
        stale: list[str] = []
        for start in range(0, len(members), _WORKFLOW_BATCH):
            batch = members[start : start + _WORKFLOW_BATCH]
            for workflow_id, raw in zip(batch, await self._workflow_texts(batch), strict=True):
                if raw and json.loads(raw).get("status", "running") == status:
                    current.append(workflow_id)
                else:
                    stale.append(workflow_id)
        for start in range(0, len(stale), _WORKFLOW_BATCH):
            batch = stale[start : start + _WORKFLOW_BATCH]
            await self._eval(_LUA_DROP_STALE_STATUS, 2, key, self.key("wf"), status, *batch)
        return current

    async def iter_workflows(
        self, statuses: Sequence[str], *, batch_size: int = 100
    ) -> AsyncIterator[list[dict[str, Any]]]:
        # The ids are copied inside Redis in one step and popped from the copy, so
        # status changes meanwhile neither hide nor repeat a workflow.
        pending = self.key("wf", "iter", new_id("iter"))
        sources = [self.key("wf", "status", status) for status in statuses]
        if not await self.client.sunionstore(pending, sources):
            return
        while True:
            await self.client.expire(pending, _WORKFLOW_ITER_TTL)
            ids = await self.client.spop(pending, batch_size)
            if not ids:
                return
            raws = await self.client.mget([self.key("wf", workflow_id) for workflow_id in ids])
            documents = [load_workflow_document(raw) for raw in raws if raw]
            batch = [d for d in documents if d.get("status", "running") in statuses]
            if batch:
                yield batch

    # -- outbox ----------------------------------------------------------------------
    def _outbox_keys(self) -> tuple[str, str, str]:
        return (
            self.key("outbox"),
            self.key("outbox", "processing"),
            self.key("outbox", "claims"),
        )

    async def consume_outbox(
        self,
        *,
        limit: int = 100,
        claimed_by: str | None = None,
        lease_seconds: float | None = None,
    ) -> list[OutboxRecord]:
        records: list[OutboxRecord] = []
        now_ts = utcnow().timestamp()
        leased = claimed_by is not None and lease_seconds is not None
        lease = lease_seconds if leased and lease_seconds is not None else _OUTBOX_LEASE_SECONDS
        consumed = await self._eval(
            _LUA_OUTBOX_CONSUME,
            3,
            *self._outbox_keys(),
            now_ts,
            limit,
            json.dumps({"claimed_by": claimed_by, "lease_expires": now_ts + lease}),
            json.dumps({"claimed_by": None, "lease_expires": now_ts + _OUTBOX_LEASE_SECONDS}),
        )
        for raw in consumed:
            data = json.loads(raw)
            records.append(
                OutboxRecord(
                    id=data["id"],
                    invocation_id=data["invocation_id"],
                    message_json=raw,
                    created_at=None,
                    sent_at=None,
                    claimed_by=claimed_by,
                    lease_expires_at=from_epoch(now_ts + lease_seconds) if lease_seconds else None,
                    attempts=int(data.get("attempts", 0)),
                    last_error=data.get("last_error"),
                )
            )
        return records

    async def mark_outbox_sent(self, outbox_ids: list[str] | tuple[str, ...]) -> None:
        wanted = set(outbox_ids)
        # A recovered (expired) claim is back in the pending list, so clear the
        # id from both lists rather than only the in-flight one.
        for list_key in (self.key("outbox", "processing"), self.key("outbox")):
            members = await self.client.lrange(list_key, 0, -1)
            for raw in members:
                data = json.loads(raw)
                if data.get("id") in wanted:
                    await self.client.lrem(list_key, 1, raw)
                    await self.client.hdel(self.key("outbox", "claims"), data["id"])

    async def record_outbox_failure(self, outbox_ids: Sequence[str], error: str) -> None:
        members = await self.client.lrange(self.key("outbox", "processing"), 0, -1)
        wanted = set(outbox_ids)
        for raw in reversed(members):  # each goes to the front: keeps their order
            data = json.loads(raw)
            if data.get("id") in wanted:
                data["attempts"] = int(data.get("attempts", 0)) + 1
                data["last_error"] = error
                await self._eval(
                    _LUA_OUTBOX_RELEASE, 3, *self._outbox_keys(), raw, json.dumps(data), data["id"]
                )

    async def recover_expired_outbox(self, *, now: datetime) -> list[OutboxRecord]:
        recovered = await self._eval(
            _LUA_OUTBOX_RECOVER, 3, *self._outbox_keys(), to_utc(now).timestamp()
        )
        records = [(raw, json.loads(raw)) for raw in recovered]
        return [
            OutboxRecord(id=data["id"], invocation_id=data["invocation_id"], message_json=raw)
            for raw, data in records
        ]

    async def count_unsent_outbox(self) -> int:
        pending = await self.client.llen(self.key("outbox"))
        processing = await self.client.llen(self.key("outbox", "processing"))
        return int(pending) + int(processing)

    # -- maintenance --------------------------------------------------------------------
    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        return {"redis": 0}

    async def delete_finished_invocations(
        self, *, before: datetime, limit: int = 200, cursor: str | None = None
    ) -> tuple[list[str], str | None]:
        cutoff = to_utc(before).timestamp()
        following, entries = await self.client.zscan(
            self.key("idx", "inv", "created"), int(cursor or 0), count=limit
        )
        ids = [invocation_id for invocation_id, created in entries if created < cutoff]
        if cursor is None or self._retention_needed is None:
            # Reading these once per pass is enough: an invocation can only become
            # needed again by finishing anew, and then it is no longer old.
            self._retention_needed = await self._needed_invocations()
        ids = [i for i in ids if i not in self._retention_needed]
        deleted: list[str] = []
        for start in range(0, len(ids), _RETENTION_BATCH):
            deleted += await self._eval(
                _LUA_DELETE_FINISHED, 1, self.key(""), cutoff, *ids[start : start + _RETENTION_BATCH]
            )
        return deleted, str(following) if int(following) else None

    async def _needed_invocations(self) -> set[str]:
        """Invocations with an unresolved dead letter or an unfinished one-off schedule."""
        needed: set[str] = set()
        letters = list(await self.client.lrange(self.key("dlq", "all"), 0, -1))
        for start in range(0, len(letters), _RECOVERY_BATCH):
            pipe = self.client.pipeline(transaction=False)
            for letter in letters[start : start + _RECOVERY_BATCH]:
                pipe.hmget(self.key("dlq", letter), "invocation_id", "resolved")
            for invocation_id, resolved in await pipe.execute():
                if invocation_id is not None and not _loads(resolved):
                    needed.add(str(_loads(invocation_id)))
        schedules = list(await self.client.smembers(self.key("sch", "all")))
        for start in range(0, len(schedules), _RECOVERY_BATCH):
            pipe = self.client.pipeline(transaction=False)
            for schedule in schedules[start : start + _RECOVERY_BATCH]:
                pipe.hmget(self.key("sch", schedule), "options", "status")
            for options, status in await pipe.execute():
                if options and _loads(status) not in ("completed", "deleted"):
                    needed.add(str((_loads(options) or {}).get("invocation_id")))
        return needed


def _ts_or_none(value: float | None) -> Any:
    return from_epoch(value) if value is not None else None


def _loads(raw: str | None) -> Any:
    """JSON-parse a hash value with a raw fallback (defensive against
    mixed writers)."""
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return raw


def _filter_fields(filter: InvocationFilter) -> list[str]:
    """Hash fields that ``_matches_filter`` compares for *filter*."""
    names = [
        "task_name", "queue", "worker_id", "tenant",
        "correlation_id", "schedule_id", "workflow_id", "tags",
    ]
    fields = [name for name in names if getattr(filter, name) not in (None, ())]
    if filter.since is not None or filter.until is not None:
        fields.append("created_at")
    if fields or filter.status is not None or filter.statuses:
        fields.append("status")  # also tells whether the record exists
    return fields


def _matches_filter(invocation: TaskInvocation, filter: InvocationFilter) -> bool:
    if filter.status is not None and invocation.status is not filter.status:
        return False
    if filter.statuses and invocation.status not in filter.statuses:
        return False
    if filter.task_name is not None and invocation.task_name != filter.task_name:
        return False
    if filter.queue is not None and invocation.queue != filter.queue:
        return False
    if filter.worker_id is not None and invocation.worker_id != filter.worker_id:
        return False
    if filter.tenant is not None and invocation.tenant != filter.tenant:
        return False
    if filter.correlation_id is not None and invocation.correlation_id != filter.correlation_id:
        return False
    if filter.schedule_id is not None and invocation.schedule_id != filter.schedule_id:
        return False
    if filter.workflow_id is not None and invocation.workflow_id != filter.workflow_id:
        return False
    if filter.tags and not set(filter.tags).intersection(invocation.tags):
        return False
    if filter.since is not None and invocation.created_at is not None and invocation.created_at < filter.since:
        return False
    if filter.until is not None and invocation.created_at is not None and invocation.created_at > filter.until:
        return False
    return True


# ====================================================================== #
# Results
# ====================================================================== #
class RedisResultStore(_RedisBase):
    """Redis-backed result store with TTL-based retention."""

    async def save_result(self, record: ResultRecord) -> None:
        key = self.key("res", record.invocation_id)
        mapping = {
            "payload": base64.b64encode(record.payload).decode("ascii"),
            "format": record.format,
            "result_type": record.result_type,
            "created_at": (record.created_at or utcnow()).timestamp(),
            "expires_at": to_utc(record.expires_at).timestamp() if record.expires_at else None,
        }
        ttl = (to_utc(record.expires_at) - utcnow()).total_seconds() if record.expires_at else 0
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(key, mapping={k: json.dumps(v, default=str) for k, v in mapping.items()})
        if ttl > 0:
            pipe.expire(key, int(ttl) + 1)
        else:
            pipe.persist(key)  # do not inherit the TTL of an overwritten result
        await pipe.execute()

    async def get_result(self, invocation_id: str) -> ResultRecord | None:
        mapping = await self.client.hgetall(self.key("res", invocation_id))
        if not mapping:
            return None
        # Every field is JSON-encoded, as in the persistence hashes. Results of
        # older versions have no ``expires_at``.
        values = {name: json.loads(raw) for name, raw in mapping.items()}
        created, expires = values.get("created_at"), values.get("expires_at")
        return ResultRecord(
            invocation_id=invocation_id,
            payload=base64.b64decode(values["payload"]),
            format=values["format"],
            result_type=values["result_type"],
            created_at=from_epoch(created) if created else None,
            expires_at=from_epoch(expires) if expires else None,
        )

    async def delete_result(self, invocation_id: str) -> None:
        await self.client.delete(self.key("res", invocation_id))

    async def delete_results(self, invocation_ids: Sequence[str]) -> None:
        if invocation_ids:
            await self.client.delete(*(self.key("res", i) for i in invocation_ids))

    async def purge_expired(self, now: datetime) -> int:
        return 0  # Redis TTL handles expiry


# ====================================================================== #
# Coordination
# ====================================================================== #
class RedisCoordination(_RedisBase):
    """Distributed locks (with fencing), counters and lease sets on Redis."""

    def capabilities(self) -> dict[str, Any]:
        return {"distributed": True}

    async def acquire_lock(
        self, key: str, *, owner: str, ttl: float, now: datetime
    ) -> Any | None:
        lock_key = self.key("lock", key)
        result = await self._eval(_LUA_LOCK_ACQUIRE, 1, lock_key, owner, int(ttl * 1000))
        if not result:
            return None
        from taskflow.backends.base import FenceToken

        return FenceToken(
            key=key,
            owner=owner,
            fence=int(result),
            expires_at=to_utc(now) + timedelta(seconds=ttl),
        )

    async def release_lock(self, key: str, *, owner: str, fence: int) -> bool:
        lock_key = self.key("lock", key)
        result = await self._eval(_LUA_LOCK_OP, 1, lock_key, f"{owner}:{fence}", "release", 0)
        return bool(int(result or 0))

    async def renew_lock(
        self, key: str, *, owner: str, fence: int, ttl: float, now: datetime
    ) -> datetime | None:
        lock_key = self.key("lock", key)
        result = await self._eval(
            _LUA_LOCK_OP, 1, lock_key, f"{owner}:{fence}", "renew", int(ttl * 1000)
        )
        if not result:
            return None
        return to_utc(now) + timedelta(seconds=ttl)

    async def incr_window_counter(
        self, key: str, *, window: float, now: datetime, amount: int = 1
    ) -> int:
        bucket = int(to_utc(now).timestamp() // window)
        counter_key = self.key("ctr", key, str(bucket))
        result = await self._eval(
            _LUA_COUNTER, 1, counter_key, amount, int(window * 1000)
        )
        return int(result)

    async def record_and_count(
        self, key: str, *, window: float, now: datetime, limit_hint: int = 0
    ) -> int:
        events_key = self.key("events", key)
        now_ts = to_utc(now).timestamp()
        member = f"{now_ts}:{uuid.uuid4().hex[:8]}"
        result = await self._eval(
            _LUA_SLIDING_WINDOW,
            1,
            events_key,
            now_ts - window,
            now_ts,
            member,
            int(window) + 1,
            limit_hint,
        )
        return int(result)

    async def token_bucket_take(
        self, key: str, *, capacity: int, refill_rate: float, now: datetime, cost: int = 1
    ) -> tuple[bool, float]:
        bucket_key = self.key("bucket", key)
        result = await self._eval(
            _LUA_TOKEN_BUCKET, 1, bucket_key, capacity, refill_rate, to_utc(now).timestamp(), cost
        )
        return bool(int(result[0])), float(result[1])

    async def lease_set_add(self, key: str, member: str, *, ttl: float, now: datetime) -> bool:
        set_key = self.key("lset", key)
        now_ts = to_utc(now).timestamp()
        result = await self._eval(
            _LUA_LEASE_SET_ADD, 1, set_key, member, now_ts, now_ts + ttl
        )
        return bool(int(result or 0))

    async def lease_set_remove(self, key: str, member: str) -> bool:
        return bool(await self.client.zrem(self.key("lset", key), member))

    async def lease_set_try_add(
        self, key: str, member: str, *, limit: int, ttl: float, now: datetime
    ) -> bool:
        now_ts = to_utc(now).timestamp()
        result = await self._eval(
            _LUA_LEASE_SET_ADD, 1, self.key("lset", key), member, now_ts, now_ts + ttl, limit
        )
        return bool(int(result or 0))

    async def lease_set_renew(
        self, leases: Sequence[tuple[str, str]], *, ttl: float, now: datetime
    ) -> None:
        now_ts = to_utc(now).timestamp()
        await self._eval(
            _LUA_LEASE_SET_RENEW,
            len(leases),
            *(self.key("lset", key) for key, _ in leases),
            now_ts,
            now_ts + ttl,
            *(member for _, member in leases),
        )

    async def lease_set_count(self, key: str, *, now: datetime) -> int:
        set_key = self.key("lset", key)
        await self.client.zremrangebyscore(set_key, "-inf", to_utc(now).timestamp())
        return int(await self.client.zcard(set_key))

    async def lease_set_has(self, key: str, member: str, *, now: datetime) -> bool:
        score = await self.client.zscore(self.key("lset", key), member)
        return score is not None and float(score) > to_utc(now).timestamp()

    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        return {"redis": 0}


