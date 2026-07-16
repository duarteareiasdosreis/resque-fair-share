module Resque
  module FairShare
    # Backfills per-partition sub-queues from the existing main Resque queue.
    # Safe to run while workers are active (new jobs are dual-written by hooks).
    module Migration
      BATCH_SIZE = 500

      def self.perform(queue, partition_key: nil)
        key = partition_key || Resque::FairShare.configuration.partition_key
        namespace = Resque.redis.namespace
        queue_key = "#{namespace}:queue:#{queue}"
        raw_redis = Resque.redis.redis

        offset = 0
        migrated = 0

        loop do
          items = raw_redis.lrange(queue_key, offset, offset + BATCH_SIZE - 1)
          break if items.empty?

          migrated += migrate_batch(items, queue, key, namespace, raw_redis)
          offset += BATCH_SIZE
        end

        migrated
      end

      def self.migrate_batch(items, queue, key, namespace, raw_redis)
        count = 0
        items.each do |item|
          partition_value = extract_value(JSON.parse(item)['args'], key)
          next unless partition_value

          sub_key = "#{namespace}:fair_share:#{queue}:sub:#{partition_value}"
          partitions_key = "#{namespace}:fair_share:#{queue}:partitions"

          raw_redis.rpush(sub_key, item)
          raw_redis.zadd(partitions_key, 0, partition_value.to_s, nx: true)
          count += 1
        end
        count
      end

      def self.extract_value(args, key)
        return nil unless args.is_a?(Array)

        hash = args.find { |a| a.is_a?(Hash) }
        return nil unless hash

        hash[key.to_s] || hash[key.to_sym]
      end

      private_class_method :migrate_batch, :extract_value
    end
  end
end
