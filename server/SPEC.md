# VynRelay Server Specification (Pseudocode Definition)

**Status:** Canonical v1.0  
**Scope:** Language-agnostic protocol, engine behavior, persistence contract, embedding API, and conformance tests for all VynRelay server implementations (`server/typescript/`, `server/rust/`, and future languages).

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHOULD**, **SHOULD NOT**, and **MAY** in this document are to be interpreted as described in RFC 2119.

---

## 1. Overview & Conformance Principles

1. **Single Source of Truth**: Every server implementation under `server/<language>/` MUST implement the wire protocol, routing rules, lifecycle semantics, persistence schema, and error codes defined in this specification.
2. **Cross-SDK Wire Compatibility**: Any VynRelay client SDK (`sdk/typescript`, `sdk/react`, `sdk/vue`, `sdk/flutter`, `sdk/go`, or future SDKs) MUST be able to connect seamlessly to any conformant server implementation over WebSocket or SSE without client changes.
3. **Cross-Language Cluster Interoperability**: Servers connected to the same Redis instance via `RedisStore` MUST share identical key naming, Sorted Set scores, JSON record shapes, and Pub/Sub channel naming so mixed-language nodes can coexist in the same cluster.
4. **Ephemeral by Default**: Topics default to `persistence: false` and `ackRequired: false` unless explicitly configured.

---

## 2. Canonical Data Structures

All JSON field names on the wire MUST use exact `camelCase` spelling (and uppercase strings for `PacketOp`).

### 2.1 `PacketOp`

```text
enum PacketOp {
  "CONNECT",
  "CONNACK",
  "PUB",
  "SUB",
  "UNSUB",
  "ACK",
  "PING",
  "PONG",
  "REPLAY",
  "ERROR",
  "AUTH"
}
```

### 2.2 `Packet`

```text
struct Packet {
  id:        String            // REQUIRED. Unique message/request ID (e.g., nanoid).
  op:        PacketOp          // REQUIRED. Operation code.
  topic:     Option<String>    // OPTIONAL. Omit on wire when absent/null.
  payload:   Option<JSONValue> // OPTIONAL. Omit on wire when absent/null.
  timestamp: Int64             // REQUIRED. Unix epoch in milliseconds.
  ack:       Option<Bool>      // OPTIONAL. True when ACK is requested/required. Omit when absent.
}
```

- Implementations **MUST** reject incoming frames that fail JSON decoding or omit required fields (`id`, `op`, `timestamp`) or supply an unknown `op` value, responding with an `ERROR` packet.
- Implementations **SHOULD** omit `topic`, `payload`, and `ack` keys when unset (`None`/`null`/`undefined`). On outbound `PUB` packets for topics with `ackRequired == true`, `ack` **MUST** be set to `true`. On ephemeral topics (`ackRequired == false`), `ack` **SHOULD** be omitted or `false`.

### 2.3 `MessageRecord`

```text
struct MessageRecord {
  id:        String
  topic:     String
  payload:   JSONValue
  timestamp: Int64     // Unix epoch in milliseconds
}
```

### 2.4 `TopicConfig`

```text
struct TopicConfig {
  persistence:         Bool           = false
  retention:           Option<String> = Some("24h")
  ackRequired:         Bool           = false
  maxDeliveryAttempts: Int            = 5
  ackTimeoutMs:        Int            = 5000
}
```

### 2.5 `ClientSession`, `PendingAck`, and `AclAction`

```text
enum Transport { "ws", "sse" }
enum AclAction { "read", "write" }

struct PendingAck {
  packet:   Packet
  attempts: Int
  timer:    CancelableTimerHandle
}

struct ClientSession {
  id:              String
  transport:       Transport
  subscriptions:   Set<String>              // Managed in TopicManager
  lastSeen:        Int64                    // Unix epoch ms
  isAuthenticated: Bool
  user:            Option<AuthUser>         // Opaque object/value returned by upgradeHandler or authHandler
  pendingAcks:     Map<String, PendingAck>  // packet.id -> PendingAck
}
```

### 2.6 `UpgradeRequestContext` and `ServerOptions`

```text
struct UpgradeRequestContext {
  method:  String
  uri:     String                  // Path + optional query string (e.g., "/vynrelay?x-username=alice")
  headers: Map<String, String>     // Lowercase header names
}

struct ServerOptions {
  port:           Option<Int>                                              // If set, starts Dedicated Port Mode
  persistence:    PersistenceAdapter                                       // Defaults to MemoryStore
  upgradeHandler: Option<async fn(req: UpgradeRequestContext) -> Result<Option<AuthUser>, Error>>
  authHandler:    Option<async fn(token: String) -> Result<Option<AuthUser>, Error>>
  aclHandler:     Option<async fn(user: Option<AuthUser>, topic: String, action: AclAction) -> Result<Bool, Error>>
}
```

### 2.7 Standard Error Payloads

| Condition | `op` | `id` | `payload` | Connection Effect |
| :--- | :--- | :--- | :--- | :--- |
| Malformed JSON or schema failure | `ERROR` | new ID | `{ "message": "Invalid packet" }` | Keep open |
| Unauthenticated `PUB`/`SUB`/`REPLAY` | `ERROR` | `packet.id` | `{ "code": 4001, "message": "Unauthorized" }` | Keep open |
| Failed `AUTH` handshake | `ERROR` | `packet.id` | `{ "code": 4001, "message": "Unauthorized" }` | **Disconnect** |
| ACL denied (`PUB`/`SUB`/`REPLAY`) | `ERROR` | `packet.id` | `{ "code": 403, "message": "Forbidden" }` | Keep open |

---

## 3. Architecture Modes & Transport Routing Contract

Every server implementation **MUST** support both **Shared Port Mode** and **Dedicated Port Mode**.

### 3.1 Path Normalization

Before route matching, implementations **MUST** normalize an accidental duplicate prefix:

```text
function NORMALIZE_PATH(pathname: String) -> String:
  if pathname starts with "/vynrelay/vynrelay":
    return replace first "/vynrelay/vynrelay" with "/vynrelay"
  return pathname
```

### 3.2 CORS Headers

All HTTP responses under `/vynrelay/*` (including `OPTIONS` preflight, `200`, `401`, `500` on SSE, and `POST /vynrelay/packet`) **MUST** include:

```text
Access-Control-Allow-Origin: *
Access-Control-Allow-Methods: GET, POST, OPTIONS
Access-Control-Allow-Headers: Content-Type, Authorization, x-username
```

`OPTIONS` requests to `/vynrelay/*` **MUST** return `204 No Content` with those headers and an empty body.

### 3.3 Shared Port Mode

The VynRelay engine attaches to or mounts onto an existing host HTTP server/router under `/vynrelay`:

| Method / Protocol | Path | Handler |
| :--- | :--- | :--- |
| WebSocket Upgrade | `/vynrelay` (or `/vynrelay/*` when matching prefix) | `HANDLE_WS_UPGRADE` |
| `GET` | `/vynrelay/sse` | `HANDLE_SSE_CONNECT` |
| `POST` | `/vynrelay/packet` | `HANDLE_PACKET_POST` |
| `OPTIONS` | `/vynrelay/sse`, `/vynrelay/packet`, `/vynrelay/*` | `204 No Content` + CORS headers |

Any request or upgrade whose path is NOT under `/vynrelay` **MUST** pass through untouched to the host HTTP server/framework.

### 3.4 Dedicated Port Mode

When running standalone or initialized with a `port`:

- Supports **all** Shared Port Mode routes above.
- **Additionally** accepts WebSocket upgrades on `/` (so clients connecting to `ws://host:port` without `/vynrelay` work seamlessly).
- **Unmatched** HTTP requests or WebSocket upgrades **MUST** return `404 Not Found` (never hang).

---

## 4. Canonical Pseudocode Algorithms

### 4.1 Topic Matching (`MATCH_TOPIC`)

Topics are dot-delimited hierarchies (e.g., `tracker.location.device123`, `chat.room.45`).
- `*` matches **exactly one** segment at that position.
- `#` matches **zero or more** remaining segments (tail wildcard or standalone `#`).

```text
function MATCH_TOPIC(pattern: String, topic: String) -> Bool:
  if pattern == topic:
    return true
  if pattern == "#":
    return true

  patternParts = SPLIT(pattern, ".")
  topicParts   = SPLIT(topic, ".")

  for i from 0 to LENGTH(patternParts) - 1:
    p = patternParts[i]
    if p == "#":
      return true                       // matches everything from segment i onward
    if p == "*":
      if i >= LENGTH(topicParts):
        return false                    // missing segment for single-segment wildcard
      continue
    if i >= LENGTH(topicParts) or p != topicParts[i]:
      return false

  return LENGTH(patternParts) == LENGTH(topicParts)
```

### 4.2 `TopicManager` & `GET_TOPIC_CONFIG`

```text
class TopicManager:
  subscriptions: Map<String, Set<String>>   // topicPattern -> Set<clientId>

  function SUBSCRIBE(clientId, topic):
    subscriptions.getOrCreateSet(topic).add(clientId)

  function UNSUBSCRIBE(clientId, topic):
    if topic in subscriptions:
      subscriptions[topic].remove(clientId)
      if subscriptions[topic].isEmpty():
        subscriptions.remove(topic)

  function UNSUBSCRIBE_ALL(clientId):
    for (topic, clients) in subscriptions:
      clients.remove(clientId)
      if clients.isEmpty():
        subscriptions.remove(topic)

  function GET_MATCHING_SUBSCRIBERS(topic) -> Set<String>:
    result = new Set<String>()
    for (pattern, clients) in subscriptions:
      if MATCH_TOPIC(pattern, topic):
        result.addAll(clients)
    return result

function GET_TOPIC_CONFIG(topic) -> TopicConfig:
  if topic in topicConfigs:
    return topicConfigs[topic]              // exact match wins
  for (pattern, cfg) in topicConfigs:
    if MATCH_TOPIC(pattern, topic):
      return cfg                            // wildcard fallback (e.g., "orders.*")
  return TopicConfig(persistence = false, ackRequired = false, maxDeliveryAttempts = 5, ackTimeoutMs = 5000)
```

### 4.3 WebSocket Upgrade & Connection Lifecycle

```text
async function HANDLE_WS_UPGRADE(req: UpgradeRequestContext):
  upgradeUser = null
  if options.upgradeHandler != null:
    try:
      upgradeUser = await options.upgradeHandler(req)
    catch err:
      respond HTTP 500 "Internal Server Error" and close socket
      return
    if upgradeUser == null or upgradeUser == false:
      respond HTTP 401 "Unauthorized" and close socket
      return

  perform WebSocket HTTP 101 handshake
  ON_WS_CONNECT(ws, upgradeUser)

function ON_WS_CONNECT(ws, upgradeUser):
  clientId = GEN_ID()
  session = ClientSession {
    id:              clientId,
    transport:       "ws",
    subscriptions:   Set(),
    lastSeen:        NOW_MS(),
    isAuthenticated: (upgradeUser != null) or (options.authHandler == null),
    user:            upgradeUser,
    pendingAcks:     Map()
  }
  sessions[clientId] = session

  SEND(clientId, Packet {
    id:        GEN_ID(),
    op:        "CONNACK",
    payload:   { "clientId": clientId },
    timestamp: NOW_MS()
  })

  on textMessage(rawText):
    await HANDLE_MESSAGE(clientId, rawText)
  on close or error:
    HANDLE_DISCONNECT(clientId)
```

> **Important**: `upgradeHandler` **MUST** execute *before* sending `101 Switching Protocols` so unauthorized clients receive a genuine HTTP `401 Unauthorized`.

### 4.4 SSE Connection Lifecycle (`GET /vynrelay/sse`)

```text
async function HANDLE_SSE_CONNECT(req: UpgradeRequestContext):
  upgradeUser = null
  if options.upgradeHandler != null:
    try:
      upgradeUser = await options.upgradeHandler(req)
    catch err:
      respond HTTP 500 with CORS headers "Internal Server Error"
      return
    if upgradeUser == null or upgradeUser == false:
      respond HTTP 401 with CORS headers "Unauthorized"
      return

  respond HTTP 200 with headers:
    Content-Type: text/event-stream
    Cache-Control: no-cache
    Connection: keep-alive
    + CORS headers

  clientId = GEN_ID()
  session = ClientSession {
    id:              clientId,
    transport:       "sse",
    subscriptions:   Set(),
    lastSeen:        NOW_MS(),
    isAuthenticated: (upgradeUser != null) or (options.authHandler == null),
    user:            upgradeUser,
    pendingAcks:     Map()
  }
  sessions[clientId] = session

  // SSE framing: each packet is written as "data: <JSON(packet)>\n\n"
  SEND(clientId, Packet {
    id:        GEN_ID(),
    op:        "CONNACK",
    payload:   { "clientId": clientId },
    timestamp: NOW_MS()
  })

  keepAliveTimer = EVERY 30_000 ms:
    SEND(clientId, Packet { id: GEN_ID(), op: "PING", timestamp: NOW_MS() })

  on connectionClosed:
    CANCEL(keepAliveTimer)
    HANDLE_DISCONNECT(clientId)
```

### 4.5 SSE Upstream Packet Submission (`POST /vynrelay/packet`)

```text
async function HANDLE_PACKET_POST(rawBody: String):
  try:
    body = JSON_PARSE(rawBody)
  catch:
    return HTTP 400 with CORS headers "Invalid JSON"

  clientId = body.clientId
  packet   = body.packet
  if not isNonEmptyString(clientId) or packet == null:
    return HTTP 400 with CORS headers "Bad Request"

  if clientId not in sessions:
    return HTTP 404 with CORS headers "Session Not Found"

  await HANDLE_MESSAGE(clientId, JSON_STRINGIFY(packet))
  return HTTP 200 with CORS headers "OK"
```

### 4.6 Disconnect Cleanup (`HANDLE_DISCONNECT`)

```text
function HANDLE_DISCONNECT(clientId):
  session = sessions.remove(clientId)
  if session != null:
    for (_, pending) in session.pendingAcks:
      CANCEL(pending.timer)
    session.pendingAcks.clear()
  topicManager.UNSUBSCRIBE_ALL(clientId)
  close underlying socket/stream if still open
```

### 4.7 Inbound Message Dispatch (`HANDLE_MESSAGE`)

```text
async function HANDLE_MESSAGE(clientId, rawData: String):
  try:
    packet = PARSE_AND_VALIDATE_PACKET(rawData)
  catch:
    SEND(clientId, Packet {
      id:        GEN_ID(),
      op:        "ERROR",
      payload:   { "message": "Invalid packet" },
      timestamp: NOW_MS()
    })
    return

  session = sessions.get(clientId)
  if session == null:
    return
  session.lastSeen = NOW_MS()

  switch packet.op:
    case "AUTH":
      await HANDLE_AUTH(clientId, packet)

    case "PUB":
      if not session.isAuthenticated:
        REJECT_UNAUTHENTICATED(clientId, packet.id)
        return
      await HANDLE_PUBLISH(clientId, packet)

    case "SUB":
      if not session.isAuthenticated:
        REJECT_UNAUTHENTICATED(clientId, packet.id)
        return
      await HANDLE_SUBSCRIBE(clientId, packet)

    case "UNSUB":
      HANDLE_UNSUBSCRIBE(clientId, packet)

    case "REPLAY":
      if not session.isAuthenticated:
        REJECT_UNAUTHENTICATED(clientId, packet.id)
        return
      await HANDLE_REPLAY(clientId, packet)

    case "PING":
      SEND(clientId, Packet { id: packet.id, op: "PONG", timestamp: NOW_MS() })

    case "ACK":
      HANDLE_CLIENT_ACK(clientId, packet.id)

    default:
      // Ignore CONNECT, CONNACK, PONG, ERROR from client
      no-op

  // Sender-requested confirmation ACK (skip AUTH because HANDLE_AUTH already replies)
  if packet.ack == true and packet.op != "AUTH" and clientId in sessions:
    SEND(clientId, Packet { id: packet.id, op: "ACK", timestamp: NOW_MS() })
```

### 4.8 Authentication & Authorization (`HANDLE_AUTH`, `CHECK_ACL`)

```text
function REJECT_UNAUTHENTICATED(clientId, packetId):
  SEND(clientId, Packet {
    id:        packetId,
    op:        "ERROR",
    payload:   { "code": 4001, "message": "Unauthorized" },
    timestamp: NOW_MS()
  })

async function HANDLE_AUTH(clientId, packet):
  session = sessions.get(clientId)
  if session == null:
    return

  token = packet.payload?.token
  if options.authHandler != null and isNonEmptyString(token):
    try:
      user = await options.authHandler(token)
      if user != null and user != false:
        session.isAuthenticated = true
        session.user = user
        SEND(clientId, Packet { id: packet.id, op: "ACK", timestamp: NOW_MS() })
        return
    catch:
      // fall through to reject

  REJECT_UNAUTHENTICATED(clientId, packet.id)
  HANDLE_DISCONNECT(clientId)

async function CHECK_ACL(clientId, topic, action: AclAction) -> Bool:
  session = sessions.get(clientId)
  if session == null or not session.isAuthenticated:
    return false
  if options.aclHandler == null:
    return true
  try:
    return await options.aclHandler(session.user, topic, action)
  catch:
    return false
```

### 4.9 Publish, Subscribe, Unsubscribe, Replay

```text
async function HANDLE_PUBLISH(clientId, packet):
  if not isNonEmptyString(packet.topic):
    return
  if not await CHECK_ACL(clientId, packet.topic, "write"):
    SEND(clientId, Packet {
      id:        packet.id,
      op:        "ERROR",
      payload:   { "code": 403, "message": "Forbidden" },
      timestamp: NOW_MS()
    })
    return
  await SERVER_PUBLISH(packet.topic, packet.payload, id = packet.id, timestamp = packet.timestamp)

async function SERVER_PUBLISH(topic, payload, id = GEN_ID(), timestamp = NOW_MS()):
  packet = Packet { id, op: "PUB", topic, payload, timestamp }
  config = GET_TOPIC_CONFIG(topic)

  if config.persistence == true:
    await store.PUSH(topic, MessageRecord { id, topic, payload, timestamp })

  subscribers = topicManager.GET_MATCHING_SUBSCRIBERS(topic)
  for subId in subscribers:
    outbound = copy(packet)
    if config.ackRequired == true:
      outbound.ack = true
      SEND_WITH_ACK(
        subId,
        outbound,
        ackTimeoutMs = config.ackTimeoutMs ?? 5000,
        maxAttempts  = config.maxDeliveryAttempts ?? 5
      )
    else:
      outbound.ack = None   // omitted on wire
      SEND(subId, outbound)

  for callback in internalListeners.get(topic):
    try: callback(payload)
    catch: log error and continue

async function HANDLE_SUBSCRIBE(clientId, packet):
  if not isNonEmptyString(packet.topic):
    return
  if not await CHECK_ACL(clientId, packet.topic, "read"):
    SEND(clientId, Packet {
      id:        packet.id,
      op:        "ERROR",
      payload:   { "code": 403, "message": "Forbidden" },
      timestamp: NOW_MS()
    })
    return
  topicManager.SUBSCRIBE(clientId, packet.topic)

function HANDLE_UNSUBSCRIBE(clientId, packet):
  if isNonEmptyString(packet.topic):
    topicManager.UNSUBSCRIBE(clientId, packet.topic)

async function HANDLE_REPLAY(clientId, packet):
  if not isNonEmptyString(packet.topic):
    return
  if not await CHECK_ACL(clientId, packet.topic, "read"):
    SEND(clientId, Packet {
      id:        packet.id,
      op:        "ERROR",
      payload:   { "code": 403, "message": "Forbidden" },
      timestamp: NOW_MS()
    })
    return

  sinceId        = packet.payload?.sinceId
  sinceTimestamp = packet.payload?.sinceTimestamp
  messages = await store.GET_SINCE(packet.topic, sinceId, sinceTimestamp)

  for msg in messages:
    SEND(clientId, Packet {
      id:        msg.id,
      op:        "PUB",
      topic:     msg.topic,
      payload:   msg.payload,
      timestamp: msg.timestamp
    })
```

### 4.10 At-Least-Once Delivery (`SEND_WITH_ACK`, `HANDLE_CLIENT_ACK`)

```text
function SEND_WITH_ACK(clientId, packet, ackTimeoutMs, maxAttempts):
  SEND(clientId, packet)
  session = sessions.get(clientId)
  if session == null:
    return

  scheduleRetry(attempt = 1):
    timer = AFTER ackTimeoutMs:
      s = sessions.get(clientId)
      if s == null or packet.id not in s.pendingAcks:
        return                                  // already ACK'd or disconnected
      if attempt >= maxAttempts:
        s.pendingAcks.remove(packet.id)         // give up after maxAttempts total deliveries
        return
      SEND(clientId, packet)
      entry = s.pendingAcks.get(packet.id)
      if entry != null:
        entry.attempts = attempt + 1
        entry.timer    = scheduleRetry(attempt + 1)

    return timer

  session.pendingAcks[packet.id] = PendingAck { packet, attempts: 1, timer: scheduleRetry(1) }

function HANDLE_CLIENT_ACK(clientId, messageId):
  session = sessions.get(clientId)
  if session == null:
    return
  pending = session.pendingAcks.remove(messageId)
  if pending != null:
    CANCEL(pending.timer)
```

---

## 5. Persistence Adapter Interface & Cross-Language Redis Schema

### 5.1 `PersistenceAdapter` Interface

```text
interface PersistenceAdapter:
  async function PUSH(topic: String, record: MessageRecord) -> Result<()>
  async function GET_SINCE(topic: String, sinceId: Option<String>, sinceTimestamp: Option<Int64>) -> Result<List<MessageRecord>>
  async function CLEANUP(topic: String, retention: String) -> Result<()>   // Optional
```

### 5.2 `MemoryStore` Semantics

- Stores messages per topic in FIFO order, capped at **`maxPerTopic = 1000`**. When pushing exceeds `1000`, drop the oldest record.
- `GET_SINCE(topic, sinceId, sinceTimestamp)`:
  1. Look up `records` for `topic` (empty list if missing).
  2. If `sinceId` is provided and found at index `idx`, return `records[idx + 1 ..]`.
  3. Else if `sinceTimestamp` is provided, return all records where `record.timestamp > sinceTimestamp`.
  4. Else return all stored `records`.

### 5.3 `RedisStore` Schema (Cross-Language Interoperability)

All server languages **MUST** use the exact Redis structures below:

- **Sorted Set key**: `vynrelay:topic:<topic>`
  - **Score**: `record.timestamp` (Unix epoch ms, numeric)
  - **Member**: `JSON(MessageRecord)`
  - **TTL**: `EXPIRE key ttlSeconds` (default `86400` seconds = 24 hours)
- **Pub/Sub backplane channel**: `vynrelay:pub:<topic>`
  - **Message**: `JSON(MessageRecord)`
  - Multi-node deployments **SHOULD** deduplicate messages by `record.id` when fanning out backplane deliveries to avoid echoing a node's own published messages.
- **`GET_SINCE` query**:
  - When `sinceId` is set: `ZRANGEBYSCORE key -inf +inf`, parse JSON records, find index of `r.id == sinceId`; if found return `records[idx + 1 ..]`, else return `records`.
  - When `sinceTimestamp` is set: `ZRANGEBYSCORE key sinceTimestamp +inf`, parse JSON records (implementations MAY apply strict `>` or inclusive `>=` only if documented; strict `>` after `sinceTimestamp` matches `MemoryStore`).
  - When neither is set: `ZRANGEBYSCORE key 0 +inf`.

---

## 6. Public Embedding API & Standalone Environment Contract

### 6.1 Required Library API

Idiomatic naming per language (`camelCase` in TS/JS, `snake_case` in Rust/Python, `PascalCase` in Go/C#) **MUST** expose equivalents of:

1. Construct/Start engine (`new` / `start`) accepting `ServerOptions`.
2. Attach or export router for Shared Port Mode (`attach(httpServer)` in Node, `router()` in Axum/Rust).
3. `setTopicConfig(topicPattern, config)`.
4. `publish(topic, payload, optionalId?, optionalTimestamp?)`.
5. `internalSubscribe(topic, callback)` and `internalUnsubscribe(topic, callbackOrId)`.
6. `close()` (graceful shutdown of sockets, timers, and listener).

### 6.2 Standalone Binary / Runner Environment Variables

Every standalone entrypoint **MUST** read the following environment variables:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | TCP port to bind on `0.0.0.0`. |
| `PERSISTENCE` | `memory` | `memory` or `redis`. |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URI when `PERSISTENCE=redis`. |
| `AUTH_TOKEN` | *(unset)* | Optional static bearer token. When unset, server runs in Open Mode (`authHandler` accepts all / not enforced). When set, `AUTH` packets must supply matching token. |

---

## 7. Mandatory Conformance Test Matrix

Every `server/<language>/` implementation **MUST** pass all 18 scenarios across 6 test suites before being marked conformant:

### Suite 1 — Basic Pub/Sub & Protocol Helpers
1. Sends `CONNACK` with non-empty `payload.clientId` upon WS connection (`/` in Dedicated Mode and `/vynrelay` in both modes).
2. Delivers published `PUB` packet to subscribed client(s).
3. Routes hierarchical wildcard subscriptions (`*` single segment, `#` multi-segment).
4. Does NOT deliver to a client after `UNSUB`.
5. Responds to `PING` with `PONG` preserving packet `id`.
6. Replies with `ERROR` on invalid JSON or invalid packet schema.

### Suite 2 — Authentication (`upgradeHandler` & `AUTH`)
7. Allows `PUB` / `SUB` after valid `AUTH` packet (`ACK` returned with matching `id`).
8. Rejects unauthenticated `PUB`, `SUB`, and `REPLAY` with `ERROR { code: 4001 }`.
9. Rejects invalid `AUTH` token with `ERROR { code: 4001 }` and disconnects the session.
10. Rejects failing `upgradeHandler` on WS/SSE with HTTP `401 Unauthorized` before upgrading.

### Suite 3 — Topic-Level ACLs
11. Allows authorized user (`aclHandler -> true`) to `PUB`, `SUB`, and `REPLAY`.
12. Blocks unauthorized `PUB`, `SUB`, and `REPLAY` (`aclHandler -> false`) with `ERROR { code: 403 }`.

### Suite 4 — At-Least-Once Delivery (ACKs)
13. Sets `ack: true` on outbound `PUB` packets for `ackRequired` topics (including wildcard `TopicConfig` patterns like `orders.*`).
14. Retries delivery up to `maxDeliveryAttempts` when subscriber does not send `ACK`.
15. Stops retrying once subscriber sends `ACK` with matching `id`, and omits `ack: true` on ephemeral topics.

### Suite 5 — SSE Transport & CORS
16. `GET /vynrelay/sse` returns HTTP `200`, `Content-Type: text/event-stream`, and streams `CONNACK`.
17. `POST /vynrelay/packet` accepts `{ clientId, packet }` (`200 OK`) for `SUB`/`PUB`, handles `OPTIONS` (`204` + CORS headers), returns `404` for unknown session, and `400` for invalid JSON/body.

### Suite 6 — Persistence, Replay & Shared Port Mode
18. Persists messages for `persistence: true` topics, serves `REPLAY` by `sinceId` and `sinceTimestamp`, invokes `internalSubscribe` listeners on `publish()`, and serves host HTTP routes untouched alongside `/vynrelay` in Shared Port Mode (returning `404` on unknown paths in Dedicated Port Mode).
