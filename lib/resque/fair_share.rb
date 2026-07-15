require "resque"
require_relative "fair_share/version"
require_relative "fair_share/configuration"

module Resque
  module FairShare
    class << self
      def configuration
        @configuration ||= Configuration.new
      end

      def configure
        yield(configuration)
      end

      def reset_configuration!
        @configuration = Configuration.new
      end
    end
  end
end
