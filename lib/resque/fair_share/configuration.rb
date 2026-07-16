module Resque
  module FairShare
    class Configuration
      # @return [Symbol] Dequeue strategy (:sub_queues or :legacy_scan).
      attr_accessor :dequeue_strategy

      # @return [Integer] Number of queue items the Lua script examines per dequeue (legacy_scan only).
      attr_accessor :scan_size

      # @return [Integer] Hard cap on concurrent jobs per partition across all workers.
      attr_accessor :max_in_flight

      # @return [Symbol] Job argument key used to identify partitions (e.g. :account_id, :tenant_id).
      attr_accessor :partition_key

      # @return [Integer, nil] Zero-based index into the job args array for positional partition extraction.
      attr_accessor :partition_index

      # @return [#gauge, nil] Optional StatsD-compatible client for emitting per-partition depth gauges.
      attr_accessor :statsd_client

      def initialize
        @dequeue_strategy = :sub_queues
        @scan_size = 100
        @max_in_flight = 50
        @partition_key = :account_id
        @partition_index = nil
        @statsd_client = nil
      end
    end
  end
end
