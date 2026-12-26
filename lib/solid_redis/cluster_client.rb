# frozen_string_literal: true

module SolidRedis
  # Routes commands to the cluster node owning their key slot and follows
  # MOVED/ASK redirections. Holds one Client per node; all of them belong to
  # the Ractor that created this object.
  class ClusterClient
    REDIRECTION = /\A(MOVED|ASK) (\d+) (\S+):(\d+)\z/
    RETRY_DELAY = 0.05
    SLOT_CACHE_LIMIT = 1_024
    TRANSIENT_ERRORS = %w[TRYAGAIN CLUSTERDOWN].freeze

    attr_reader :config

    def initialize(config, name: nil)
      @config = config
      @name = name
      @clients = {}
      @used = {}.compare_by_identity
      @slot_cache = {}
      @state = config.state
    end

    def call(*command)
      call_v(command)
    end

    def call_v(command)
      route(command, :if_safe) { |client| client.call_v(command) }
    end

    # See Client#idempotent_call.
    def idempotent_call(*command)
      idempotent_call_v(command)
    end

    def idempotent_call_v(command)
      route(command, :always) { |client| client.idempotent_call_v(command) }
    end

    def blocking_call(timeout, *command)
      blocking_call_v(timeout, command)
    end

    def blocking_call_v(timeout, command)
      route(command, :never) { |client| client.blocking_call_v(timeout, command) }
    end

    # Groups commands by node, runs one pipeline per node and restores the
    # original order. Redirected commands are replayed individually. If a
    # connection fails, nothing is sent again.
    def pipelined(exception: true)
      pipeline = Client::Pipeline.new
      yield pipeline
      return [] if pipeline.commands.empty?

      results = distribute(pipeline)
      if exception && (error = results.find { |result| result.is_a?(CommandError) })
        raise error
      end

      results
    end

    # See Client#with_deadline.
    def with_deadline(seconds)
      Deadline.within(seconds) { yield self }
    end

    def connected?
      @clients.values.any?(&:connected?)
    end

    def close
      clients = @clients.values
      @clients = {}
      @used.clear
      clients.each(&:close)
      self
    end

    # See Client#recycle. Only the nodes used during the loan are concerned.
    def recycle
      return if @used.empty?

      @used.each_key(&:recycle)
      @used.clear
    end

    def server_url
      @clients.keys.join(",")
    end

    private

    def distribute(pipeline)
      unknown = false
      commands = pipeline.commands
      declared = pipeline.declared
      answered = []
      results = Array.new(commands.length)
      commands.each_with_index.group_by { |command, _| node_for(command) }.each do |node, group|
        client = client_for(node)
        replies = client.pipelined(exception: false) { |batch| group.each { |command, _| batch.call_v(command) } }
        group.each_with_index { |(_, index), position| results[index] = replies[position] }
        answered << group
      rescue ConnectionError => error
        unknown = error.outcome_unknown?
        forget(node, client)
        raise
      end

      results.each_with_index do |result, index|
        next unless elsewhere?(result)

        results[index] = begin
          declared&.key?(index) ? idempotent_call_v(commands[index]) : call_v(commands[index])
        rescue CommandError => error
          error
        end
      end
    rescue Error => error
      # What the other nodes have already done remains.
      done = answered.flatten(1).reject { |_, index| elsewhere?(results[index]) }
      unknown ||= !done.all? { |command, _| Replay.safe?(command) }
      raise unknown ? error.outcome_unknown! : error
    end

    # True if the node has not run the command, because it belongs to another one
    # or because the cluster is changing.
    def elsewhere?(result)
      result.is_a?(CommandError) && (result.message.match?(REDIRECTION) || transient_error?(result))
    end

    def route(command, again)
      unknown = false
      node = node_for(command)
      redirections = 0
      attempts = 0
      asking = false

      loop do
        client = client_for(node)
        client.call_v(["ASKING"]) if asking
        return yield(client)
      rescue CommandError => error
        redirection = error.message.match(REDIRECTION)
        if redirection
          redirections += 1
          raise FailoverError, "Too many cluster redirections: #{error.message}" if redirections > config.max_redirections

          slot = Integer(redirection[2])
          host = redirection[3]
          port = Integer(redirection[4])
          asking = redirection[1] == "ASK"
          node = asking ? @state.node(host, port) : @state.move(slot, host, port)
        elsif error.message.start_with?("TRYAGAIN", "CLUSTERDOWN")
          redirections += 1
          raise FailoverError, "Cluster unavailable: #{error.message}" if redirections > config.max_redirections

          asking = false
          sleep Deadline.cap(RETRY_DELAY)
          @state.refresh
          node = node_for(command)
        else
          raise
        end
      rescue ConnectionError => error
        unknown ||= error.outcome_unknown?
        forget(node, client)
        # What the caller had set on this node is gone: nothing is sent again.
        raise if client&.lost? || Deadline.over?

        drop(node)
        raise if again == :never || (unknown && again == :if_safe) || attempts >= config.reconnect_attempts

        attempts += 1
        config.notify(:connection_error, error.class.name, error.message)
        node = node_for(command)
      end
    rescue Error => error
      raise unknown ? error.outcome_unknown! : error
    end

    def node_for(command)
      key = Cluster::CommandKey.for(command)
      return @state.any_node unless key

      slot = @slot_cache[key]
      unless slot
        slot = Cluster::KeySlot.for(key)
        @slot_cache.clear if @slot_cache.length >= SLOT_CACHE_LIMIT
        cached_key = key.is_a?(String) && !key.frozen? ? key.dup.freeze : key
        @slot_cache[cached_key] = slot
      end
      @state.node_for_slot(slot)
    end

    def transient_error?(error)
      error.message.start_with?(*TRANSIENT_ERRORS)
    end

    def client_for(node)
      client = @clients[node.server_key] ||= node.new_client(name: @name)
      @used[client] = true
      client
    end

    # A client that is still connected has nothing against its node: the deadline
    # was over before anything was sent.
    def forget(node, client)
      @state.forget(node) unless client&.connected?
    end

    def drop(node)
      client = @clients.delete(node.server_key)
      @used.delete(client)
      client&.close
    end
  end
end
