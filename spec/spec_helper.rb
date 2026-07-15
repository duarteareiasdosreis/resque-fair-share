require 'resque/fair_share'
require 'redis'

REDIS = Redis.new(url: ENV.fetch('REDIS_URL', 'redis://localhost:6380/15'))

Resque.redis = REDIS

RSpec.configure do |config|
  config.expect_with :rspec do |expectations|
    expectations.include_chain_clauses_in_custom_matcher_descriptions = true
  end

  config.mock_with :rspec do |mocks|
    mocks.verify_partial_doubles = true
  end

  config.before do
    REDIS.flushdb
    Resque::FairShare.reset_configuration!
  end

  config.shared_context_metadata_behavior = :apply_to_host_groups
  config.filter_run_when_matching :focus
  config.disable_monkey_patching!
  config.order = :random
  Kernel.srand config.seed
end
