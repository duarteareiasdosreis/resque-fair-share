module Resque
  module FairShare
    # Executes the fair-share Lua dequeue script against a given queue.
    # Returns a parsed job payload Hash, or nil if no eligible job was found.
    class Dequeue
      SCRIPT = File.read(File.expand_path('../../../lua/fair_dequeue.lua', __dir__))

      def self.perform(queue)
        config = Resque::FairShare.configuration
        namespace = Resque.redis.namespace
        queue_key = "#{namespace}:queue:#{queue}"
        prefix = "#{namespace}:fair_share:#{queue}"
        partition_index = config.partition_index ? (config.partition_index + 1).to_s : '0'

        result = Resque.redis.redis.eval(
          SCRIPT,
          keys: [queue_key],
          argv: [config.scan_size, config.partition_key.to_s, prefix, config.max_in_flight, partition_index]
        )

        return unless result

        JSON.parse(result)
      end
    end
  end
end
