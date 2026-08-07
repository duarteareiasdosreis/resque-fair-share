module Resque
  module Plugins
    # Resque job hooks for fair-share scheduling.
    # Extend this module in your job class to track per-partition pending and
    # in-flight counters in Redis.
    #
    #   class MyJob
    #     extend Resque::Plugins::FairShare
    #     @queue = :default
    #     fair_share_on :account_id
    #     def self.perform(params); end
    #   end
    module FairShare
      ENQUEUE_SCRIPT = File.read(File.expand_path('../../../lua/fair_enqueue.lua', __dir__))

      def fair_share_on(key = nil, &block)
        if block
          @_fair_share_resolver = block
        elsif key
          @_fair_share_key = key
        end
      end

      def after_enqueue_fair_share(*args)
        partition_value = extract_partition_value(args)

        redis.incr(redis_key(partition_value, 'pending'))
        emit_gauge(partition_value, 'pending')

        enqueue_to_sub_queue(partition_value, args)
      end

      def before_perform_fair_share(*args)
        partition_value = extract_partition_value(args)

        in_flight_key = redis_key(partition_value, 'in_flight')
        in_flight = redis.get(in_flight_key).to_i
        unless in_flight < Resque::FairShare.configuration.max_in_flight
          re_enqueue(partition_value, args)

          raise Resque::Job::DontPerform,
                "Max in-flight limit reached for partition #{partition_value}. " \
                "Current: #{in_flight}, max: #{Resque::FairShare.configuration.max_in_flight}"
        end

        redis.incr(in_flight_key)
        update_partition_score(partition_value)
        emit_gauge(partition_value, 'in_flight')
        redis.decr(redis_key(partition_value, 'pending'))
        emit_gauge(partition_value, 'pending')
      end

      def after_perform_fair_share(*args)
        partition_value = extract_partition_value(args)

        redis.decr(redis_key(partition_value, 'in_flight'))
        update_partition_score(partition_value)
        emit_gauge(partition_value, 'in_flight')
      end

      def on_failure_fair_share(_exception, *args)
        partition_value = extract_partition_value(args)

        redis.decr(redis_key(partition_value, 'in_flight'))
        update_partition_score(partition_value)
        emit_gauge(partition_value, 'in_flight')
      end

      private

      def fair_share_partition_key
        @_fair_share_key || Resque::FairShare.configuration.partition_key
      end

      def redis_key(partition_value, counter_type)
        "fair_share:#{@queue}:#{partition_value}:#{counter_type}"
      end

      def redis
        Resque.redis
      end

      def extract_partition_value(args)
        if @_fair_share_resolver
          value = @_fair_share_resolver.call(args)
          raise ArgumentError, 'fair_share_on block returned nil' unless value

          return value
        end

        key = fair_share_partition_key
        hash = args.find { |a| a.is_a?(Hash) }
        raise ArgumentError, 'No hash argument found in job arguments' unless hash

        value = hash[key.to_s] || hash[key]
        raise ArgumentError, "Partition key #{key} not found in job arguments" unless value

        value
      end

      def emit_gauge(partition_value, counter_type)
        client = Resque::FairShare.configuration.statsd_client
        return unless client

        value = redis.get(redis_key(partition_value, counter_type)).to_i
        partition_key = Resque::FairShare.configuration.partition_key
        client.gauge(
          "resque.fair_share.#{counter_type}",
          value,
          tags: ["queue:#{@queue}", "#{partition_key}:#{partition_value}"]
        )
      end

      def enqueue_to_sub_queue(partition_value, args)
        return unless Resque::FairShare.configuration.dequeue_strategy == :sub_queues

        namespace = Resque.redis.namespace
        sub_key = "#{namespace}:fair_share:#{@queue}:sub:#{partition_value}"
        partitions_key = "#{namespace}:fair_share:#{@queue}:partitions"
        job_json = Resque.encode(class: to_s, args: args)

        Resque.redis.redis.eval(
          ENQUEUE_SCRIPT,
          keys: [sub_key, partitions_key],
          argv: [job_json, partition_value.to_s]
        )
      end

      def update_partition_score(partition_value)
        return unless Resque::FairShare.configuration.dequeue_strategy == :sub_queues

        namespace = Resque.redis.namespace
        partitions_key = "#{namespace}:fair_share:#{@queue}:partitions"
        in_flight = redis.get(redis_key(partition_value, 'in_flight')).to_i

        # Update ZSET score to reflect current in_flight count (only if member exists)
        Resque.redis.redis.zadd(partitions_key, in_flight, partition_value.to_s, xx: true)
      end

      def re_enqueue(partition_value, args)
        Resque.push(@queue.to_s, class: to_s, args: args)
        enqueue_to_sub_queue(partition_value, args)
      end
    end
  end
end
