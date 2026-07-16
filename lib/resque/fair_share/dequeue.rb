module Resque
  module FairShare
    class Dequeue
      LEGACY_SCRIPT = File.read(File.expand_path('../../../lua/fair_dequeue.lua', __dir__))
      SUB_QUEUE_SCRIPT = File.read(File.expand_path('../../../lua/fair_dequeue_v2.lua', __dir__))

      def self.perform(queue)
        config = Resque::FairShare.configuration

        if config.dequeue_strategy == :sub_queues
          perform_sub_queues(queue, config)
        else
          perform_legacy(queue, config)
        end
      end

      def self.perform_sub_queues(queue, config)
        namespace = Resque.redis.namespace
        partitions_key = "#{namespace}:fair_share:#{queue}:partitions"
        queue_key = "#{namespace}:queue:#{queue}"
        sub_prefix = "#{namespace}:fair_share:#{queue}:sub:"
        in_flight_prefix = "#{namespace}:fair_share:#{queue}:"

        result = Resque.redis.redis.eval(
          SUB_QUEUE_SCRIPT,
          keys: [partitions_key, queue_key],
          argv: [sub_prefix, in_flight_prefix, config.max_in_flight]
        )

        return unless result

        JSON.parse(result)
      end

      def self.perform_legacy(queue, config)
        namespace = Resque.redis.namespace
        queue_key = "#{namespace}:queue:#{queue}"
        prefix = "#{namespace}:fair_share:#{queue}"
        partition_index = config.partition_index ? (config.partition_index + 1).to_s : '0'

        result = Resque.redis.redis.eval(
          LEGACY_SCRIPT,
          keys: [queue_key],
          argv: [config.scan_size, config.partition_key.to_s, prefix, config.max_in_flight, partition_index]
        )

        return unless result

        JSON.parse(result)
      end

      private_class_method :perform_sub_queues, :perform_legacy
    end
  end
end
