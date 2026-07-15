module Resque
  module FairShare
    class Configuration
      attr_accessor :scan_size, :max_in_flight_per_account, :account_key, :statsd_client

      def initialize
        @scan_size = 100
        @max_in_flight_per_account = 50
        @account_key = :account_id
        @statsd_client = nil
      end
    end
  end
end
