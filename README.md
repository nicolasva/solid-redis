# Solid Redis

[![Build Status](https://github.com/nicolasva/solid-redis/actions/workflows/ci.yml/badge.svg)](https://github.com/nicolasva/solid-redis/actions/workflows/ci.yml)
[![Gem Version](https://badge.fury.io/rb/solid-redis.svg)](https://rubygems.org/gems/solid-redis)
[![Downloads](https://img.shields.io/gem/dt/solid-redis?style=flat)](https://rubygems.org/gems/solid-redis)
[![Documentation Status](https://img.shields.io/badge/docs-RubyDoc.info-blue.svg)](https://www.rubydoc.info/gems/solid-redis)

`solid-redis` is a dependency-free Redis client designed around Ractor
isolation. Its Redis, Sentinel, and Cluster specifications are immutable and
shareable; every Ractor creates and retains its own resolution state, slot
table, mutex, pool, clients, and sockets.

It supports standalone Redis, Sentinel failover, Redis Cluster routing,
pipelines, blocking commands, and Pub/Sub. It does not depend on or patch
`redis-client`.

The implementation intentionally composes two small gems from the same
author:

- [`base-service`](https://github.com/nicolasva/base-service) executes each
  Sentinel resolution and Cluster topology discovery and returns its immutable
  result and endpoint errors;
- [`callback-collection`](https://github.com/nicolasva/callback-collection)
  provides immutable lifecycle event handlers.

## Architecture

```text
                       RUBY
                         |
             immutable/shareable config
                         |
        +----------------+----------------+
        |                |                |
     Ractor A         Ractor B         Ractor C
        |                |                |
  SentinelState A  SentinelState B  SentinelState C
        |                |                |
     Mutex A          Mutex B          Mutex C
        |                |                |
      Pool A           Pool B           Pool C
        |                |                |
     Socket A         Socket B         Socket C
        |                |                |
        +----------------+----------------+
                         |
                   Redis/Sentinel
```

`SolidRedis::SentinelConfig` contains only declarative values. It can therefore
cross a Ractor boundary. Its first use in each Ractor creates a
`SolidRedis::SentinelState` in `Ractor.current` storage. The state owns:

- the cached Redis target;
- the current Sentinel ordering;
- dynamically discovered Sentinels;
- temporary Sentinel clients;
- a mutex protecting threads in that Ractor.

Sentinel connections are opened only while resolving a target and are then
closed. Resolution is cached until `reset` or a connection/failover error.

`SolidRedis::ClusterConfig` follows the same pattern: the shareable
specification holds the seed nodes, and each Ractor keeps a
`SolidRedis::ClusterState` with its slot table, one client per node, and its
own mutex. `MOVED` replies update only the local table. Pub/Sub subscriptions
and blocking commands likewise run on connections owned by the calling Ractor.

## Requirements

Ruby **3.1 or newer** is required (tested on 3.1, 3.2, 3.3, 3.4, and 4.0).
Ruby 2.7 and 3.0 are not supported: the `Ractor` API this gem is built on
was introduced in 3.0, and the per-Ractor storage semantics are verified
from 3.1 onwards. Ruby >= 4.0 is recommended for workloads that run several
threads inside several Ractors (see the CRuby limitation below).

## Installation

```ruby
gem "solid-redis"
```

```sh
bundle install
```

## Direct Redis usage

```ruby
require "solid_redis"

config = SolidRedis.config(
  url: "redis://localhost:6379/0",
  timeout: 1.0,
  reconnect_attempts: 1
)

client = config.new_client
client.call("SET", "answer", 42)
client.call("GET", "answer") # => "42"
client.close
```

The client supports TCP, Unix sockets, TLS, RESP2 and RESP3 response types,
AUTH, SELECT, CLIENT SETNAME, calls, vector calls, and pipelines:

```ruby
client.pipelined do |pipeline|
  pipeline.call("SET", "first", 1)
  pipeline.call("GET", "first")
end
# => ["OK", "1"]
```

## Sentinel with Ractors

Create one immutable specification and pass it to every worker:

```ruby
SENTINEL = SolidRedis.sentinel(
  name: "mymaster",
  sentinels: [
    { host: "127.0.0.1", port: 26_380 },
    { host: "127.0.0.1", port: 26_381 }
  ],
  role: :master,
  timeout: 1.0
)

Ractor.shareable?(SENTINEL) # => true

workers = 4.times.map do
  Ractor.new(SENTINEL) do |sentinel|
    pool = sentinel.new_pool(size: 5)
    pool.call("PING")
  ensure
    pool&.close
  end
end

workers.map(&:value) # => ["PONG", "PONG", "PONG", "PONG"]
# On Ruby 3.x, use workers.map(&:take) instead.
```

Each Ractor resolves `mymaster` independently on first use. A connection error
invalidates only that Ractor's cached target and causes its next connection
attempt to query Sentinel again.

For replicas, pass `role: :replica` (the `:slave` alias is accepted).
Unavailable replicas marked `s_down`, `o_down`, or `disconnected` are ignored.

Sentinel credentials and TLS are independent from Redis credentials and TLS:

```ruby
SolidRedis.sentinel(
  name: "mymaster",
  sentinels: ["rediss://sentinel-user:secret@sentinel.example:26379"],
  username: "redis-user",
  password: "redis-secret",
  ssl: true,
  ssl_params: { verify_mode: OpenSSL::SSL::VERIFY_PEER },
  sentinel_ssl: true,
  sentinel_ssl_params: { verify_mode: OpenSSL::SSL::VERIFY_PEER }
)
```

## Per-Ractor pool

`new_pool` creates a conventional thread-safe pool owned by the calling
Ractor:

```ruby
pool = SENTINEL.new_pool(size: 5, timeout: 1.0)

pool.with do |client|
  client.call("INCR", "jobs")
end

pool.call("GET", "jobs")
pool.close
```

The pool may be shared by threads in its owning Ractor. It must not be sent to
another Ractor. Create a separate pool inside every Ractor, as in the example
above.

## When a connection is lost

Redis may have run a command although its reply never came. SolidRedis only
sends a command again if this can do no harm:

| The connection fails | Command that only reads | `idempotent_call` | Any other command |
|---|---|---|---|
| before the last byte of the command has left | sent again | sent again | sent again |
| later, without a complete reply | sent again | sent again | raises |

The error is a `SolidRedis::ConnectionError`, or a subclass such as
`SolidRedis::TimeoutError`. Its `outcome_unknown?` is true if the command may
have run:

```ruby
begin
  client.call("LPUSH", "payments", payment_id)
rescue SolidRedis::ConnectionError => error
  raise unless error.outcome_unknown?

  # Redis has added the payment, will still add it, or never will.
  # Look at the list before you send the command again.
end
```

If running your command twice gives the same result, say so. It is then sent
again like a read:

```ruby
client.idempotent_call("SET", "user:1", "Ada")
client.idempotent_call("EVAL", script, 1, "job:42", token) # the script checks the token first
```

`INCR`, `LPUSH` and `PUBLISH` do not: never send them this way.

- A pipeline is sent again if none of it has left, or if each of its commands
  only reads or was added with `pipeline.idempotent_call`. A transaction also
  needs `pipeline.idempotent_call("EXEC")`.
- In the middle of a transaction, or after `WATCH`, `SELECT` or `AUTH`, nothing is
  sent again: see [Isolation between callers](#isolation-between-callers).
- Commands that SolidRedis does not know, such as those of the Redis modules,
  count as writes.
- `reconnect_attempts` limits the number of attempts. With `0`, nothing is ever
  sent again.

## Limiting the total time

`connect_timeout`, `read_timeout` and `write_timeout` limit a single wait, and one
call may wait many times. A deadline limits all that a block asks of Redis:

```ruby
pool.with(deadline: 0.5) do |client| # seconds
  client.call("GET", "session:42")
end

client.with_deadline(0.5) { client.call("GET", "session:42") } # without a pool
```

It covers the wait for a client of the pool, the connection, the lookup of the
address by Sentinel or in the cluster, the replies and the new attempts. When the
time is over, the call raises `SolidRedis::TimeoutError`, and
[`outcome_unknown?`](#when-a-connection-is-lost) tells whether Redis may have run it.

Prefer a deadline to `Timeout.timeout`, which can interrupt your program anywhere,
even while it cleans up.

- Your own code is not interrupted. If it has used up the time, the next call
  raises and sends nothing.
- The deadline counts for every client that the current thread uses in the block,
  but not for other threads. In nested blocks, the first deadline to come counts.
- Ask Redis to block for less time than the block has: with `deadline: 5`, for
  example, `client.blocking_call(3, "BLPOP", "jobs", 3)`.
- Two waits are not limited: the resolution of a host name before Ruby 4.0, and the
  connection to a Unix socket. Use an IP address if this matters.

## Blocking commands

`blocking_call(timeout, *command)` runs BLPOP, BRPOP, BZPOPMIN, XREAD BLOCK
and similar commands. The socket read timeout becomes `timeout` plus the
configured `read_timeout`; pass `nil` or `0` when Redis blocks indefinitely.

```ruby
pool.blocking_call(5, "BLPOP", "jobs", 5)   # => ["jobs", "payload"] or nil
pool.blocking_call(nil, "BLPOP", "jobs", 0) # waits forever
```

A blocking command is never sent twice, because the element may already have been
consumed: `outcome_unknown?` tells it. While it waits, its connection stays
checked out: size pools with room for concurrent blocking waiters plus regular
traffic, and keep the pool `timeout` short so other threads fail fast instead
of freezing.

## Pub/Sub

`new_subscription` opens a dedicated connection that belongs to the calling
Ractor and is never taken from a pool.

```ruby
subscription = config.new_subscription
subscription.subscribe("events").psubscribe("alerts.*")

subscription.each_message(timeout: 1.0) do |message|
  next if message.nil?          # timeout elapsed: check a stop flag here
  next unless message.message?  # skip subscribe/unsubscribe/pong events

  puts "#{message.channel}: #{message.payload}"
end
```

`Message` is a frozen struct with `type` (`:message`, `:pmessage`,
`:smessage`, `:subscribe`, `:psubscribe`, `:ssubscribe`, `:unsubscribe`,
`:punsubscribe`, `:sunsubscribe`, `:pong`), `channel`, `pattern`, and
`payload`. `next_message(timeout:)` returns one message or `nil`; `ping`
sends a keepalive answered by a `:pong` message. Sharded channels use
`ssubscribe`/`sunsubscribe`.

After a connection loss the subscription reconnects according to
`reconnect_attempts` and re-issues its tracked channels and patterns; the
confirmations flow back as `:subscribe`/`:psubscribe` messages. Regular
commands raise `SolidRedis::Error` on a subscription.

The natural Ractor pattern is one listener Ractor fanning out plain Strings to
workers:

```ruby
port = Ractor::Port.new # Ruby >= 4.0; use Ractor.yield/take on 3.x

listener = Ractor.new(CONFIG, port) do |config, port|
  subscription = config.new_subscription
  subscription.subscribe("events")
  subscription.each_message do |message|
    port << [message.channel, message.payload].freeze if message&.message?
  end
end

loop do
  channel, payload = port.receive
  # dispatch to application Ractors
end
```

## Redis Cluster

`SolidRedis.cluster` builds an immutable, shareable specification from seed
nodes. Each Ractor discovers the slot table with `CLUSTER SLOTS` on first use
and keeps it, together with one connection per node, in Ractor-local state.

```ruby
CLUSTER = SolidRedis.cluster(
  nodes: ["redis://10.0.0.1:7000", "10.0.0.2:7000"],
  password: ENV["REDIS_PASSWORD"],
  timeout: 1.0,
  max_redirections: 5
)

Ractor.shareable?(CLUSTER) # => true

client = CLUSTER.new_client
client.call("SET", "user:1", "Ada")
client.call("GET", "user:1")
client.call("MGET", "{user:1}.name", "{user:1}.email") # same slot via hash tag

client.pipelined do |pipeline|
  pipeline.call("GET", "a")   # commands are grouped into one pipeline
  pipeline.call("GET", "b")   # per node, and results come back
  pipeline.call("PING")       # in their original order
end

pool = CLUSTER.new_pool(size: 5) # a pool of cluster clients
```

Routing uses CRC16 hash slots with `{hash tag}` support and knows the key
position of EVAL/FCALL, XREAD/XREADGROUP, ZUNION-style and keyless commands.
`MOVED` updates the local slot table; `ASK` is followed once with `ASKING`;
`TRYAGAIN`/`CLUSTERDOWN` trigger a topology refresh. `CROSSSLOT` errors from
Redis are raised as `SolidRedis::CommandError`. Cluster only supports database
`0`; `blocking_call` is routed like any other command.

When a connection is lost, a command follows the [same rules](#when-a-connection-is-lost)
as with a single server. A pipeline is not sent again. If one of the nodes has
already done its part, the `outcome_unknown?` of the error is true.

## Configuration

Direct Redis options:

| Option | Default | Description |
|---|---:|---|
| `url` | | `redis://`, `rediss://`, or `unix://` URL |
| `host` | `127.0.0.1` | Redis host |
| `port` | `6379` | Redis port |
| `path` | | Unix socket path |
| `username` | | ACL username |
| `password` | | Password |
| `db` | `0` | Database number |
| `timeout` | `1.0` | Default connect/read/write timeout |
| `connect_timeout` | `timeout` | Connection timeout |
| `read_timeout` | `timeout` | Read timeout |
| `write_timeout` | `timeout` | Write timeout |
| `reconnect_attempts` | `1` | New attempts [when a connection is lost](#when-a-connection-is-lost) |
| `ssl` | `false` | Enable TLS |
| `ssl_params` | | Immutable `OpenSSL::SSL::SSLContext` attributes |

An explicit `db:` option takes precedence over a database selected by the URL
path or `?db=` query parameter. When neither specifies a database, it defaults
to `0`.

Sentinel additionally requires `name` and `sentinels`, and accepts `role`,
`sentinel_username`, `sentinel_password`, `sentinel_ssl`, and
`sentinel_ssl_params`. Sentinel defaults to two reconnect attempts.

Cluster requires `nodes` (host:port strings, `redis://` URLs, or hashes) and
accepts `max_redirections` (default `5`) plus the direct Redis options above
except `db`, which must be `0`.

All configuration is copied and deeply frozen. Proc credentials and mutable
objects such as `OpenSSL::X509::Store` are rejected because Ruby cannot make
them Ractor-shareable. Prefer immutable values and paths in TLS parameters.

## Lifecycle callbacks

Pass a shareable `CallbackCollection` through `callbacks:` to observe
`connected`, `disconnected`, `connection_error`, and `resolved` events:

```ruby
module RedisEvents
  def self.connected(url)
    Logger.info("Connected to #{url}")
  end

  def self.connection_error(type, message)
    Logger.warn("#{type}: #{message}")
  end
end

callbacks = CallbackCollection.new do |collection|
  collection.register(:connected, RedisEvents)
  collection.register(:connection_error, RedisEvents)
end

config = SolidRedis.sentinel(
  name: "mymaster",
  sentinels: [{ host: "127.0.0.1", port: 26_379 }],
  callbacks: callbacks
)
```

| Callback | Arguments |
|---|---|
| `connected` | resolved server URL |
| `disconnected` | resolved server URL |
| `connection_error` | exception class name and message |
| `resolved` | Sentinel name and resolved server URL, or `"cluster"` and the node list |

Method registration is required for a Ractor-shareable callback collection.
Block callbacks retain mutable lexical context and are therefore rejected.
Callback exceptions propagate to the caller.

## Examples

### Parallel job workers, one Ractor each

Every worker receives the same shareable Sentinel specification and builds
its own pool. Nothing but the specification and plain data crosses the
Ractor boundary.

```ruby
SENTINEL = SolidRedis.sentinel(
  name: "mymaster",
  sentinels: ["redis://sentinel-1:26379", "redis://sentinel-2:26379"],
  password: ENV.fetch("REDIS_PASSWORD"),
  timeout: 1.0
)

workers = 4.times.map do |index|
  Ractor.new(SENTINEL, index) do |sentinel, worker_id|
    pool = sentinel.new_pool(size: 2)
    processed = 0

    while (job = pool.call("RPOP", "jobs"))
      pool.call("HINCRBY", "stats", "worker:#{worker_id}", 1)
      processed += 1
    end

    processed
  ensure
    pool&.close
  end
end

workers.sum(&:value) # total processed jobs (use &:take on Ruby 3.x)
```

### Threads sharing a pool inside one Ractor

Threads within a Ractor may share a pool. On CRuby < 4.0 keep all threads in
a single Ractor (see the limitation below).

```ruby
pool = SolidRedis.config(url: "redis://localhost:6379").new_pool(size: 8)

threads = 20.times.map do |i|
  Thread.new { pool.call("SET", "key:#{i}", i) }
end
threads.each(&:join)

pool.call("DBSIZE") # => 20
pool.close
```

### Pipelines and error handling

`call` raises `SolidRedis::CommandError` on a Redis error reply. A pipeline
sends all commands in one round trip and reads every reply. By default it
then raises the first `CommandError` if any; pass `exception: false` to get
errors back in place and keep the other results.

```ruby
client = SolidRedis.config(url: "redis://localhost:6379").new_client

begin
  client.call("INCR", "not-a-number")
rescue SolidRedis::CommandError => error
  error.message # => "ERR value is not an integer or out of range"
end

client.pipelined do |pipeline|
  pipeline.call("SET", "counter", 1)
  pipeline.call("INCR", "counter")
  pipeline.call("GET", "counter")
end
# => ["OK", 2, "2"]

begin
  client.pipelined do |pipeline|
    pipeline.call("SET", "counter", "abc")
    pipeline.call("INCR", "counter") # fails; the SET was still applied
  end
rescue SolidRedis::CommandError => error
  error.message # => "ERR value is not an integer or out of range"
end

results = client.pipelined(exception: false) do |pipeline|
  pipeline.call("SET", "counter", "abc")
  pipeline.call("INCR", "counter")
  pipeline.call("GET", "counter")
end
# => ["OK", #<SolidRedis::CommandError: ERR value is not an integer...>, "abc"]

results.each { |result| raise result if result.is_a?(SolidRedis::CommandError) }
```

### Building commands dynamically

`call_v` accepts an array, which is convenient for variadic commands.

```ruby
fields = { "name" => "Ada", "language" => "Ruby" }
client.call_v(["HSET", "user:1", *fields.flatten])
client.call("HGETALL", "user:1")
# => { "name" => "Ada", "language" => "Ruby" } with RESP3
# => ["name", "Ada", "language", "Ruby"]     with RESP2
```

### Reading from replicas

Use `role: :replica` for read-only traffic and keep a separate `:master`
specification for writes. Both are shareable and resolve independently.

```ruby
WRITER = SolidRedis.sentinel(name: "mymaster", sentinels: SENTINELS, role: :master)
READER = SolidRedis.sentinel(name: "mymaster", sentinels: SENTINELS, role: :replica)

Ractor.new(WRITER, READER) do |writer, reader|
  writer.new_client.call("SET", "greeting", "hello")
  reader.new_client.call("GET", "greeting") # after replication
end
```

### Observing failover

After a connection error the Ractor's cached target is dropped and the next
attempt asks Sentinel again. Register a callback to trace it.

```ruby
module FailoverLog
  def self.connection_error(type, message) = warn("[redis] #{type}: #{message}")
  def self.resolved(name, url)             = warn("[redis] #{name} -> #{url}")
end

callbacks = CallbackCollection.new do |collection|
  collection.register(:connection_error, FailoverLog)
  collection.register(:resolved, FailoverLog)
end

sentinel = SolidRedis.sentinel(
  name: "mymaster",
  sentinels: SENTINELS,
  reconnect_attempts: 2,
  callbacks: callbacks
)

client = sentinel.new_client
client.call("PING")            # [redis] mymaster -> redis://10.0.0.15:6379
# ... master goes down, Sentinel promotes a replica ...
client.call("PING")            # [redis] ConnectionError: Connection reset by peer
                               # [redis] mymaster -> redis://10.0.0.16:6379
```

### Unix socket and TLS

```ruby
SolidRedis.config(url: "unix:///var/run/redis/redis.sock", db: 2)

SolidRedis.config(
  url: "rediss://redis.example:6380",
  ssl_params: {
    verify_mode: OpenSSL::SSL::VERIFY_PEER,
    ca_file: "/etc/ssl/certs/redis-ca.pem"
  }
)
```

## Semantics and current scope

- Clients, pools, sockets, mutexes, Sentinel runtime state, and Cluster slot
  tables are never shared between Ractors.
- Multiple threads in one Ractor share one protected Sentinel resolution or
  Cluster topology.
- A command that Redis has refused is never sent again.
- A write that Redis may have run is never sent again, unless you have declared
  it with `idempotent_call`.
- A pool waits up to its checkout timeout and then raises
  `SolidRedis::CheckoutTimeoutError`.
- Cluster clients follow up to `max_redirections` MOVED/ASK redirections and
  refresh the topology on TRYAGAIN/CLUSTERDOWN, then raise
  `SolidRedis::FailoverError`.
- Transactions helpers (MULTI/EXEC/WATCH), Cluster replica reads, middleware,
  and an asynchronous actor pool are not part of version `1.0`.

### Isolation between callers

- A reply is only delivered to the call that asked for it. When a call is
  interrupted (`Timeout.timeout`, `Thread#raise`, `Thread#kill`, a signal), its
  connection is closed and the next command opens a new one. Redis may still
  run the interrupted command. If Ruby was still opening the socket, the garbage
  collector closes it. To limit the time of a call, prefer a
  [deadline](#limiting-the-total-time): it interrupts nothing.
- What a pool block has set on its connection ends with the block: an open
  transaction, `WATCH`, `SELECT`, `AUTH`, `HELLO`, `CLIENT` settings, `READONLY`.
  The connection is closed instead of being lent again. To avoid a reconnection
  per block, set the database, the user and the name in the configuration.
- If the connection is lost while a transaction, `WATCH`, `SELECT`, `AUTH`,
  `HELLO` or a `CLIENT` setting other than the name is in force, the commands
  that follow raise `SolidRedis::ConnectionError`: on a new connection they
  would have another meaning. This lasts until the end of the pool block, or
  until `Client#close`.
- Threads that share a client wait for each other. Like a pool, a client cannot
  be used inside a `Signal.trap` block.
- After a `fork`, the child opens its own connections and leaves those of its
  parent alone.
- RESP3 push messages are skipped once `HELLO 3` has been sent.

SolidRedis trusts the server and any proxy in between to follow the protocol.
Replies carry no identifier, so a peer that sends one too many can shift those
that follow. Unexpected data closes the connection when it is seen: right after
a reply, or on a connection that has been idle for more than 10 ms. Use TLS on
a network that you do not control.

### Known CRuby limitation

Ractor support in CRuby is still experimental. On CRuby 3.3 and 3.4, running
**multiple threads inside multiple Ractors simultaneously** can hang
intermittently in the VM scheduler. This is reproducible with plain
`Thread` + CPU work in bare Ractors, without solid-redis, and is fixed
by the Ractor rewrite in CRuby >= 4.0 (verified by
`test/ractor_stress_test.rb`, which is skipped on older Rubies).
Safe patterns on CRuby 3.x:

- one thread per Ractor (the natural Ractor model), or
- multiple threads and a pool inside a single Ractor.

Both are fully supported by this gem.

CRuby 3.3 can also hang or crash when several Ractors do I/O without a pause,
even with one thread each and without this gem. Prefer CRuby 4.0 for a program
that runs several Ractors.

An asynchronous `new_ractor_pool` would be a separate API: worker Ractors
would own connections and exchange commands/results through messages or
futures. It cannot transparently replace a block-based synchronous pool
without defining backpressure, cancellation, transaction, Pub/Sub, and
exception protocols.

## Benchmark

<!-- benchmark-results:start -->
This is a local-loopback microbenchmark, not a prediction of application
performance. It excludes Redis server CPU/RAM and network latency.
Cluster rows compare `solid-redis` with `redis-cluster-client`, the
Cluster implementation built on `redis-client`. Unsupported combinations
are reported rather than replaced with a different concurrency model.

**Environment:** Ruby 4.0.1 (arm64-darwin25); solid-redis 1.0.12; solid-resp-ractor 0.1.5; Redis server v=8.10.0 sha=00000000:1 malloc=libc bits=64 build=80fd3081013fc32b; redis-client 0.30.1; redis-cluster-client 0.17.1; Apple M2 Max, 12 logical CPUs, 96 GiB RAM, macOS 27.0.1.

Each row is measured in a fresh Ruby process. Both clients use RESP2,
identical commands and the same local Redis topology. Client order is
alternated between runs; values are medians of 6 runs.
Regular workloads warm for 2 seconds and measure
for 10 seconds. Pipeline latency is amortized
per command (batch size 50). The isolated-pool scenario creates a
five-connection pool inside each Ractor, warms it with
1,000 PINGs, then measures
100,000
PINGs per Ractor.
CPU is client-process CPU divided by wall time and may exceed 100% with
multiple Ractors. Peak RSS excludes Redis server processes. Sentinel
rows kill the master process 0.5 seconds after measurement starts and
verify that every Ractor resumes on the promoted replica. Recovery is
measured from each Ractor's first observed failure to its next successful
response; failed commands are retried after a 10 ms backoff.
Throughput counts successful commands; errors are failed commands
observed during the measured interval.
Allocation and RSS measurements include the identical sampled-latency
harness used for both clients, so they are comparative rather than
intrinsic library-only costs. `redis-cluster-client` uses its default
synchronous routing model (`concurrency: { model: :none }`).

Reproduce the full run (requires `redis-server` and `redis-cli`):

```sh
BENCHMARK_README=README.md bundle exec rake benchmark:comparison
```

### GET / SET

| Ractors | Client | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | CPU | Peak RSS | Allocations/op | Errors/run |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `redis-client` | 34,632 | 0.029 | 0.037 | 0.049 | 59.6% | 41.5 MiB | 17.4 | 0 |
| 1 | `solid-redis` | 41,376 | 0.023 | 0.030 | 0.037 | 62.1% | 41.8 MiB | 6.4 | 0 |
| 2 | `redis-client` | 58,185 | 0.034 | 0.043 | 0.061 | 105.2% | 41.6 MiB | 17.4 | 0 |
| 2 | `solid-redis` | 65,803 | 0.030 | 0.040 | 0.053 | 105.4% | 42.4 MiB | 6.4 | 0 |
| 4 | `redis-client` | 82,319 | 0.046 | 0.070 | 0.101 | 198.4% | 42.1 MiB | 17.4 | 0 |
| 4 | `solid-redis` | 88,094 | 0.044 | 0.065 | 0.082 | 193.5% | 42.1 MiB | 6.4 | 0 |
| 8 | `redis-client` | 111,697 | 0.067 | 0.106 | 0.184 | 361.5% | 43.1 MiB | 17.4 | 0 |
| 8 | `solid-redis` | 115,578 | 0.066 | 0.100 | 0.150 | 345.1% | 42.5 MiB | 6.4 | 0 |

### Pipelines

| Ractors | Client | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | CPU | Peak RSS | Allocations/op | Errors/run |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `redis-client` | 300,934 | 0.003 | 0.004 | 0.009 | 79.3% | 41.5 MiB | 12.6 | 0 |
| 1 | `solid-redis` | 412,001 | 0.002 | 0.003 | 0.005 | 71.9% | 48.2 MiB | 5.0 | 0 |
| 2 | `redis-client` | 541,581 | 0.003 | 0.005 | 0.010 | 152.5% | 42.4 MiB | 12.6 | 0 |
| 2 | `solid-redis` | 731,288 | 0.003 | 0.003 | 0.009 | 135.8% | 49.0 MiB | 5.0 | 0 |
| 4 | `redis-client` | 914,400 | 0.004 | 0.007 | 0.021 | 261.7% | 46.3 MiB | 12.6 | 0 |
| 4 | `solid-redis` | 1,223,058 | 0.003 | 0.006 | 0.010 | 231.8% | 43.7 MiB | 5.0 | 0 |
| 8 | `redis-client` | 1,134,020 | 0.006 | 0.014 | 0.018 | 395.9% | 44.1 MiB | 12.6 | 0 |
| 8 | `solid-redis` | 1,554,051 | 0.004 | 0.009 | 0.013 | 338.8% | 47.6 MiB | 5.0 | 0 |

### Isolated pool per Ractor

| Ractors | Client | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | CPU | Peak RSS | Allocations/op | Errors/run |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `redis-client` | unsupported: Ractor isolation error (`connection_pool` uses non-shareable global state) | — | — | — | — | — | — | — |
| 1 | `solid-redis` | 42,368 | 0.022 | 0.028 | 0.032 | 63.8% | 40.5 MiB | 7.0 | 0 |
| 2 | `redis-client` | unsupported: Ractor isolation error (`connection_pool` uses non-shareable global state) | — | — | — | — | — | — | — |
| 2 | `solid-redis` | 69,389 | 0.028 | 0.038 | 0.046 | 110.1% | 40.5 MiB | 7.0 | 0 |
| 4 | `redis-client` | unsupported: Ractor isolation error (`connection_pool` uses non-shareable global state) | — | — | — | — | — | — | — |
| 4 | `solid-redis` | 92,417 | 0.042 | 0.061 | 0.074 | 198.1% | 40.9 MiB | 7.0 | 0 |
| 8 | `redis-client` | unsupported: Ractor isolation error (`connection_pool` uses non-shareable global state) | — | — | — | — | — | — | — |
| 8 | `solid-redis` | 118,656 | 0.064 | 0.097 | 0.135 | 358.6% | 42.2 MiB | 7.0 | 0 |

### Cluster

| Ractors | Client | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | CPU | Peak RSS | Allocations/op | Errors/run |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `redis-client` | 29,183 | 0.033 | 0.041 | 0.052 | 63.9% | 41.5 MiB | 19.4 | 0 |
| 1 | `solid-redis` | 35,344 | 0.028 | 0.036 | 0.050 | 60.5% | 41.2 MiB | 7.4 | 0 |
| 2 | `redis-client` | 54,145 | 0.036 | 0.048 | 0.069 | 119.8% | 42.6 MiB | 19.4 | 0 |
| 2 | `solid-redis` | 61,010 | 0.032 | 0.044 | 0.055 | 109.8% | 43.0 MiB | 7.4 | 0 |
| 4 | `redis-client` | 79,750 | 0.049 | 0.067 | 0.087 | 217.9% | 44.8 MiB | 19.4 | 0 |
| 4 | `solid-redis` | 88,123 | 0.045 | 0.061 | 0.073 | 201.6% | 42.2 MiB | 7.4 | 0 |
| 8 | `redis-client` | 108,980 | 0.068 | 0.109 | 0.171 | 409.5% | 51.5 MiB | 19.4 | 0 |
| 8 | `solid-redis` | 115,581 | 0.065 | 0.099 | 0.166 | 383.2% | 43.5 MiB | 7.4 | 0 |

### Sentinel master crash

| Ractors | Client | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | Recovery p50 (ms) | Recovery max (ms) | CPU | Peak RSS | Allocations/op | Errors/run |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `redis-client` | 29,192 | 0.029 | 0.035 | 0.044 | 1341.2 | 1341.2 | 53.3% | 44.3 MiB | 17.5 | 72 |
| 1 | `solid-redis` | 34,830 | 0.024 | 0.030 | 0.038 | 1313.2 | 1313.2 | 54.7% | 46.0 MiB | 6.5 | 72 |
| 2 | `redis-client` | 49,478 | 0.034 | 0.043 | 0.061 | 1312.1 | 1312.1 | 95.1% | 47.0 MiB | 17.5 | 199 |
| 2 | `solid-redis` | 55,090 | 0.030 | 0.040 | 0.057 | 1318.9 | 1318.9 | 92.7% | 46.5 MiB | 6.5 | 201 |
| 4 | `redis-client` | 72,239 | 0.046 | 0.068 | 0.104 | 1317.0 | 1317.0 | 176.2% | 46.6 MiB | 17.6 | 402 |
| 4 | `solid-redis` | 76,965 | 0.044 | 0.065 | 0.084 | 1308.7 | 1308.8 | 169.8% | 45.7 MiB | 6.6 | 388 |
| 8 | `redis-client` | 93,291 | 0.068 | 0.112 | 0.202 | 1334.5 | 1334.8 | 318.8% | 46.4 MiB | 17.7 | 700 |
| 8 | `solid-redis` | 98,686 | 0.066 | 0.102 | 0.161 | 1315.2 | 1315.5 | 303.5% | 46.0 MiB | 6.6 | 684 |
<!-- benchmark-results:end -->

## Development

```sh
bundle install
bundle exec rake
```

The default task runs the Minitest suite and builds the gem in `pkg/`. CI runs
both on Ruby 3.1 through 4.0. The test suite includes bounded thread/Ractor
stress and fault injection for truncated responses, timeouts, reconnects,
Sentinel, and Cluster errors, and interrupts pooled calls at every step.

Benchmarks and their comparison-only dependencies are maintained in the
sibling `bench_mark_redis` project. Run its short throughput smoke test with:

```sh
cd ../bench_mark_redis
SOLID_REDIS_PATH=../solid-redis bundle install
bundle exec rake throughput
```

The suite needs no running Redis: it uses in-process fake servers.
`test/support/fake_redis_server.rb` speaks RESP2/RESP3, Sentinel, Pub/Sub and a
three-node Cluster topology; `test/support/mini_redis.rb` adds sessions and can
hold a reply back at any byte. To try a specific Ruby version:

```sh
RBENV_VERSION=4.0.1 rbenv exec bundle exec rake test
```

To exercise the client against a real server, start `redis-server` and run
snippets from the examples above with `bundle exec ruby -Ilib`. A local
cluster for manual checks can be created with three
`redis-server --port 700X --cluster-enabled yes` processes followed by
`redis-cli --cluster create 127.0.0.1:7000 127.0.0.1:7001 127.0.0.1:7002 --cluster-yes`.

The changelog lives in `CHANGELOG.md`; add an entry for every release.

## Publishing

Releases use RubyGems Trusted Publishing. Configure a pending trusted
publisher for `nicolasva/solid-redis`, workflow `release.yml`, environment
`release`, then push a tag matching `SolidRedis::VERSION`.
