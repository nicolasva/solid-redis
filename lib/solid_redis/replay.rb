# frozen_string_literal: true

module SolidRedis
  # Which commands may be sent again when their reply is lost.
  #
  # Redis may already have run such a command, so running it twice must change
  # nothing: it only reads, or only concerns its own connection, which is gone.
  # A command that is not listed here counts as a write, and so do those of the
  # modules of Redis. Its caller gets an error, which is safe, and can declare
  # it with Client#idempotent_call.
  #
  # EXEC and WAIT are left out on purpose: they depend on the commands that the
  # lost connection has received before.
  module Replay
    SAFE = Ractor.make_shareable({
      **%w[
        ARCOUNT ARGET ARGETRANGE ARGREP ARINFO ARLASTITEMS ARLEN ARMGET ARNEXT AROP ARSCAN BITCOUNT BITFIELD_RO BITPOS
        DBSIZE DIGEST DUMP EVALSHA_RO EVAL_RO EXISTS EXPIRETIME FCALL_RO GEODIST GEOHASH GEOPOS GEORADIUSBYMEMBER_RO
        GEORADIUS_RO GEOSEARCH GET GETBIT GETRANGE HEXISTS HEXPIRETIME HGET HGETALL HKEYS HLEN HMGET HPEXPIRETIME HPTTL
        HRANDFIELD HSCAN HSTRLEN HTTL HVALS KEYS LCS LINDEX LLEN LPOS LRANGE MGET PEXPIRETIME PFCOUNT PTTL RANDOMKEY
        SCAN SCARD SDIFF SDIFFCARD SINTER SINTERCARD SISMEMBER SMEMBERS SMISMEMBER SORT_RO SRANDMEMBER SSCAN STRLEN
        SUBSTR SUNION SUNIONCARD TOUCH TTL TYPE VCARD VDIM VEMB VGETATTR VINFO VISMEMBER VLINKS VRANDMEMBER VRANGE VSIM
        XLEN XPENDING XRANGE XREAD XREVRANGE ZCARD ZCOUNT ZDIFF ZINTER ZINTERCARD ZLEXCOUNT ZMSCORE ZRANDMEMBER ZRANGE
        ZRANGEBYLEX ZRANGEBYSCORE ZRANK ZREVRANGE ZREVRANGEBYLEX ZREVRANGEBYSCORE ZREVRANK ZSCAN ZSCORE ZUNION
        COMMAND ECHO INFO LASTSAVE LOLWUT PING ROLE TIME
        ASKING AUTH DISCARD HELLO MULTI QUIT READONLY READWRITE RESET SELECT UNWATCH WATCH
      ].to_h { |name| [name, true] },
      # These depend on their subcommand.
      "ACL" => %w[CAT DRYRUN GETUSER HELP LIST USERS WHOAMI],
      "CLIENT" => %w[GETNAME GETREDIR HELP ID INFO LIST NO-EVICT NO-TOUCH SETINFO SETNAME TRACKING TRACKINGINFO],
      "CLUSTER" => %w[
        COUNT-FAILURE-REPORTS COUNTKEYSINSLOT GETKEYSINSLOT HELP INFO KEYSLOT LINKS MYID MYSHARDID NODES REPLICAS SHARDS
        SLAVES SLOT-STATS SLOTS
      ],
      "CONFIG" => %w[GET HELP],
      "FUNCTION" => %w[DUMP HELP LIST STATS],
      "LATENCY" => %w[DOCTOR GRAPH HELP HISTOGRAM HISTORY LATEST],
      "MEMORY" => %w[DOCTOR HELP MALLOC-STATS STATS USAGE],
      "MODULE" => %w[HELP LIST],
      "OBJECT" => %w[ENCODING FREQ HELP IDLETIME REFCOUNT],
      "PUBSUB" => %w[CHANNELS HELP NUMPAT NUMSUB SHARDCHANNELS SHARDNUMSUB],
      "SCRIPT" => %w[EXISTS HELP],
      "SENTINEL" => %w[CKQUORUM GET-MASTER-ADDR-BY-NAME HELP INFO-CACHE MASTER MASTERS MYID REPLICAS SENTINELS SLAVES],
      "SLOWLOG" => %w[GET HELP LEN],
      "XINFO" => %w[CONSUMERS GROUPS HELP STREAM],
    })

    module_function

    # Only called once a connection has failed.
    def safe?(command)
      name, option = Session.words(command)
      entry = SAFE[name]
      entry == true || (!entry.nil? && entry.include?(option))
    end
  end
end
