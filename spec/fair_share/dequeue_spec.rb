RSpec.describe Resque::FairShare::Dequeue do
  before do
    Resque::FairShare.configure do |config|
      config.partition_key = :tenant_id
      config.scan_size = 100
    end
  end

  describe '.perform' do
    it 'selects the job from the partition with lowest in-flight' do
      # Simulate a queue with jobs from two partitions
      Resque.push('default', class: 'JobA', args: [{ 'tenant_id' => 1 }])
      Resque.push('default', class: 'JobA', args: [{ 'tenant_id' => 1 }])
      Resque.push('default', class: 'JobA', args: [{ 'tenant_id' => 1 }])
      Resque.push('default', class: 'JobB', args: [{ 'tenant_id' => 2 }])

      # Partition 1 already has 3 in-flight, partition 2 has 0
      Resque.redis.set('fair_share:default:1:in_flight', 3)
      Resque.redis.set('fair_share:default:2:in_flight', 0)

      job = described_class.perform('default')

      expect(job['args'].first['tenant_id']).to eq(2)
    end

    it 'picks first available when all partitions have equal in-flight' do
      Resque.push('default', class: 'JobA', args: [{ 'tenant_id' => 1 }])
      Resque.push('default', class: 'JobB', args: [{ 'tenant_id' => 2 }])

      Resque.redis.set('fair_share:default:1:in_flight', 0)
      Resque.redis.set('fair_share:default:2:in_flight', 0)

      job = described_class.perform('default')

      # First in queue wins on tie
      expect(job['args'].first['tenant_id']).to eq(1)
    end

    it 'skips partitions at max in-flight' do
      Resque::FairShare.configure do |config|
        config.partition_key = :tenant_id
        config.max_in_flight = 2
      end

      Resque.push('default', class: 'JobA', args: [{ 'tenant_id' => 1 }])
      Resque.push('default', class: 'JobB', args: [{ 'tenant_id' => 2 }])

      Resque.redis.set('fair_share:default:1:in_flight', 2)
      Resque.redis.set('fair_share:default:2:in_flight', 0)

      job = described_class.perform('default')

      expect(job['args'].first['tenant_id']).to eq(2)
    end

    it 'returns nil when queue is empty' do
      job = described_class.perform('default')
      expect(job).to be_nil
    end

    context 'with a custom Redis namespace' do
      around do |example|
        original_redis = Resque.redis
        Resque.redis = Redis::Namespace.new('custom:app', redis: REDIS)
        REDIS.flushdb
        example.run
      ensure
        Resque.redis = original_redis
      end

      it 'uses the namespace for queue and counter keys' do
        Resque.push('default', class: 'JobA', args: [{ 'tenant_id' => 1 }])
        Resque.push('default', class: 'JobB', args: [{ 'tenant_id' => 2 }])

        Resque.redis.set('fair_share:default:1:in_flight', 5)
        Resque.redis.set('fair_share:default:2:in_flight', 0)

        job = described_class.perform('default')

        expect(job['args'].first['tenant_id']).to eq(2)
      end
    end
  end
end
