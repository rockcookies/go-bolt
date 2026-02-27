package server

import "github.com/redis/go-redis/v9"

// pullMsgScript atomically pops a msgId from the ready queue (LIST)
// and adds it to the ack queue (ZSET) with the ack deadline as score.
//
// KEYS[1] = readyQueueKey (LIST)
// KEYS[2] = ackQueueKey (ZSET)
// ARGV[1] = ack deadline timestamp (ms)
//
// Returns: the msgId string, or nil if the ready queue is empty.
var pullMsgScript = redis.NewScript(`
local msgid = redis.call("rpop", KEYS[1])
if msgid then
  redis.call("zadd", KEYS[2], ARGV[1], tostring(msgid))
end
return msgid
`)

// zremLpushScript atomically removes N msgIds from a source ZSET
// and pushes them into a destination LIST.
//
// KEYS[1] = source ZSET (waitingQueue or ackQueue)
// KEYS[2] = destination LIST (readyQueue)
// ARGV[1] = count of msgIds (N)
// ARGV[2..N+1] = the msgIds to move
//
// Used by: checkTrigger (waiting→ready), checkTimeout (ack→ready), ack(false) (ack→ready).
var zremLpushScript = redis.NewScript(`
local k = tonumber(ARGV[1]) + 1
for i = 2, k do
  redis.call('zrem', KEYS[1], ARGV[i])
  redis.call('lpush', KEYS[2], ARGV[i])
end
return 1
`)
