# frozen_string_literal: true

module SolidRedis
  # Per-Ractor Cluster runtime: the slot table, the node configurations and
  # the mutex protecting them. Never shared between Ractors.
  class ClusterState
    def initialize(specification)
      @specification = specification
      @mutex = Deadline::Lock.new
      @slots = Array.new(Cluster::KeySlot::SLOTS)
      @nodes = {}
      @failed = []
      @turn = 0
      @discovered = false
    end

    def discovered?
      @mutex.synchronize { @discovered }
    end

    # Returns the master Config owning +slot+, discovering the topology when
    # it is not known yet.
    def node_for_slot(slot)
      node = @slots[slot]
      return node if node

      @mutex.synchronize do
        discover unless @discovered
        node = @slots[slot]
        if node.nil?
          discover
          node = @slots[slot]
        end
        node || raise(ConnectionError, "No cluster node serves slot #{slot}")
      end
    end

    def nodes
      @mutex.synchronize do
        discover if !@discovered || @nodes.empty?
        @nodes.values
      end
    end

    def any_node
      nodes.first
    end

    # Applies a MOVED redirection locally without a full topology refresh.
    def move(slot, host, port)
      @mutex.synchronize do
        key = node_key(host, port)
        node = @nodes[key] ||= node_config(host, port)
        @slots[slot] = node
        node
      end
    end

    def node(host, port)
      @mutex.synchronize { @nodes[node_key(host, port)] ||= node_config(host, port) }
    end

    # To be called when +node+ has failed. The next call for one of its slots
    # asks the other nodes who owns it now, and +node+ last. Nothing to do if the
    # topology has already been replaced.
    def forget(node)
      @mutex.synchronize do
        key = node_key(node.host, node.port)
        next unless @nodes[key].equal?(node)

        @slots = @slots.map { |owner| owner unless owner.equal?(node) }
        @failed |= [{ host: node.host, port: node.port }]
        @nodes.delete(key)
      end
    end

    def reset
      @mutex.synchronize do
        @discovered = false
        @slots.fill(nil)
        @nodes.clear
      end
    end

    def refresh
      @mutex.synchronize { discover }
    end

    private

    # Must be called with the mutex held.
    def discover
      endpoints = @nodes.values.map { |config| { host: config.host, port: config.port } }
      endpoints |= @specification.node_endpoints | @failed
      result = Cluster::DiscoverService.call(specification: @specification, endpoints: endpoints.rotate(@turn))
      # The errors are those of the nodes that were asked before.
      unless result.result
        # A deadline may have left no time for the others: they come first next time.
        @turn += 1
        Deadline.check
        details = result.errors.map(&:message).join("; ")
        raise ConnectionError, "No cluster node reachable: #{details}"
      end

      # Replaced once complete: an interruption halfway would leave the callers
      # that follow without a node.
      slots = Array.new(Cluster::KeySlot::SLOTS)
      nodes = {}
      result.result[:ranges].each do |range|
        key = node_key(range[:master][:host], range[:master][:port])
        node = nodes[key] ||= node_config(range[:master][:host], range[:master][:port])
        (range[:from]..range[:to]).each { |slot| slots[slot] = node }
      end
      @slots = slots
      @nodes = nodes
      @failed = []
      @turn = 0
      @discovered = true
      @specification.notify(:resolved, "cluster", @nodes.keys.join(","))
    end

    def node_key(host, port)
      "#{host}:#{port}"
    end

    # Node clients never retry on their own: ClusterClient owns the retry so
    # that a topology refresh happens between attempts.
    def node_config(host, port)
      Config.new(**@specification.redis_client_options, host: host, port: port, reconnect_attempts: 0)
    end
  end
end
