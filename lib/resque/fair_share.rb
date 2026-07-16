require 'resque'
require_relative 'fair_share/version'
require_relative 'fair_share/configuration'
require_relative 'plugins/fair_share'
require_relative 'fair_share/hooks'
require_relative 'fair_share/dequeue'
require_relative 'fair_share/reserve'
require_relative 'fair_share/migration'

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
