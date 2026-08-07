RSpec.describe 'StatsD integration' do
  let(:statsd) { instance_double('StatsD') }

  let(:job_class) do
    Class.new do
      extend Resque::Plugins::FairShare

      @queue = :default

      def self.perform(tenant_id:, data:); end
    end
  end

  before do
    Resque::FairShare.configure do |config|
      config.partition_key = :tenant_id
      config.statsd_client = statsd
    end
  end

  describe 'after_enqueue_fair_share' do
    it 'emits a pending gauge' do
      expect(statsd).to receive(:gauge).with('resque.fair_share.pending', 1, tags: ['queue:default', 'tenant_id:42'])

      job_class.after_enqueue_fair_share(tenant_id: 42, data: 'some_data')
    end
  end

  describe 'before_perform_fair_share' do
    it 'emits pending and in_flight gauges' do
      Resque.redis.set('fair_share:default:42:pending', 1)

      expect(statsd).to receive(:gauge).with('resque.fair_share.pending', 0, tags: ['queue:default', 'tenant_id:42'])
      expect(statsd).to receive(:gauge).with('resque.fair_share.in_flight', 1, tags: ['queue:default', 'tenant_id:42'])

      job_class.before_perform_fair_share(tenant_id: 42, data: 'x')
    end
  end

  describe 'after_perform_fair_share' do
    it 'emits an in_flight gauge' do
      Resque.redis.set('fair_share:default:42:in_flight', 1)

      expect(statsd).to receive(:gauge).with('resque.fair_share.in_flight', 0, tags: ['queue:default', 'tenant_id:42'])

      job_class.after_perform_fair_share(tenant_id: 42, data: 'x')
    end
  end

  describe 'on_failure_fair_share' do
    it 'emits an in_flight gauge' do
      Resque.redis.set('fair_share:default:42:in_flight', 1)

      expect(statsd).to receive(:gauge).with('resque.fair_share.in_flight', 0, tags: ['queue:default', 'tenant_id:42'])

      job_class.on_failure_fair_share(StandardError.new('boom'), tenant_id: 42, data: 'x')
    end
  end

  describe 'when statsd_client is nil' do
    before do
      Resque::FairShare.configure do |config|
        config.statsd_client = nil
      end
    end

    it 'does not raise' do
      expect do
        job_class.after_enqueue_fair_share(tenant_id: 42, data: 'x')
      end.not_to raise_error
    end
  end
end
