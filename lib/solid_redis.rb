# frozen_string_literal: true

require "base_service"
require "callback_collection"
require "solid_resp_ractor"

require_relative "solid_redis/version"
require_relative "solid_redis/errors"
require_relative "solid_redis/shareable"
require_relative "solid_redis/deadline"
require_relative "solid_redis/lock"
require_relative "solid_redis/config"
require_relative "solid_redis/resp"
require_relative "solid_redis/session"
require_relative "solid_redis/replay"
require_relative "solid_redis/connection"
require_relative "solid_redis/client"
require_relative "solid_redis/subscription"
require_relative "solid_redis/sentinel/resolve_service"
require_relative "solid_redis/sentinel_state"
require_relative "solid_redis/sentinel_config"
require_relative "solid_redis/cluster/key_slot"
require_relative "solid_redis/cluster/command_key"
require_relative "solid_redis/cluster/discover_service"
require_relative "solid_redis/cluster_state"
require_relative "solid_redis/cluster_config"
require_relative "solid_redis/cluster_client"
require_relative "solid_redis/pool"

module SolidRedis
  module_function

  def config(**options)
    Config.new(**options)
  end

  def sentinel(**options)
    SentinelConfig.new(**options)
  end

  def cluster(**options)
    ClusterConfig.new(**options)
  end
end
