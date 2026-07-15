require_relative '../plugins/fair_share'

module Resque
  module FairShare
    # @deprecated Use {Resque::Plugins::FairShare} directly.
    Hooks = Resque::Plugins::FairShare
  end
end
