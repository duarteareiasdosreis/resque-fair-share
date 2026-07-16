RSpec.describe Resque::FairShare::Dequeue do
  before do
    Resque::FairShare.configure do |config|
      config.partition_key = :tenant_id
      config.scan_size = 100
    end
  end

  def push_job(queue, partition_value, job_class = 'JobA')
    job_json = Resque.encode('class' => job_class, 'args' => [{ 'tenant_id' => partition_value }])
    namespace = Resque.redis.namespace

    Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
    Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{partition_value}", job_json)
    Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, partition_value.to_s)
  end

  def set_in_flight(queue, partition_value, count)
    namespace = Resque.redis.namespace
    Resque.redis.redis.set("#{namespace}:fair_share:#{queue}:#{partition_value}:in_flight", count)
    Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", count, partition_value.to_s)
  end

  describe '.perform' do
    it 'selects the job from the partition with lowest in-flight' do
      push_job('default', 1)
      push_job('default', 1)
      push_job('default', 1)
      push_job('default', 2)

      set_in_flight('default', 1, 3)
      set_in_flight('default', 2, 0)

      job = described_class.perform('default')

      expect(job['args'].first['tenant_id']).to eq(2)
    end

    it 'picks first available when all partitions have equal in-flight' do
      push_job('default', 1)
      push_job('default', 2)

      set_in_flight('default', 1, 0)
      set_in_flight('default', 2, 0)

      job = described_class.perform('default')

      expect(job['args'].first['tenant_id']).to eq(1).or eq(2)
    end

    it 'skips partitions at max in-flight' do
      Resque::FairShare.configure do |config|
        config.partition_key = :tenant_id
        config.max_in_flight = 2
      end

      push_job('default', 1)
      push_job('default', 2)

      set_in_flight('default', 1, 2)
      set_in_flight('default', 2, 0)

      job = described_class.perform('default')

      expect(job['args'].first['tenant_id']).to eq(2)
    end

    it 'returns nil when queue is empty' do
      job = described_class.perform('default')
      expect(job).to be_nil
    end

    it 'returns nil when all partitions are at max in-flight' do
      Resque::FairShare.configure do |config|
        config.partition_key = :tenant_id
        config.max_in_flight = 2
      end

      push_job('default', 1)
      push_job('default', 2)

      set_in_flight('default', 1, 2)
      set_in_flight('default', 2, 2)

      job = described_class.perform('default')
      expect(job).to be_nil
    end

    it 'removes the partition from registry when sub-queue is drained' do
      push_job('default', 1)

      set_in_flight('default', 1, 0)

      described_class.perform('default')

      namespace = Resque.redis.namespace
      members = Resque.redis.redis.zrange("#{namespace}:fair_share:default:partitions", 0, -1)
      expect(members).to be_empty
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
        push_job('default', 1)
        push_job('default', 2)

        set_in_flight('default', 1, 5)
        set_in_flight('default', 2, 0)

        job = described_class.perform('default')

        expect(job['args'].first['tenant_id']).to eq(2)
      end
    end

    context 'with legacy_scan strategy' do
      before do
        Resque::FairShare.configure do |config|
          config.dequeue_strategy = :legacy_scan
          config.partition_key = :tenant_id
          config.scan_size = 100
        end
      end

      it 'falls back to the original Lua scan script' do
        Resque.push('default', class: 'JobA', args: [{ 'tenant_id' => 1 }])
        Resque.push('default', class: 'JobB', args: [{ 'tenant_id' => 2 }])

        Resque.redis.set('fair_share:default:1:in_flight', 5)
        Resque.redis.set('fair_share:default:2:in_flight', 0)

        job = described_class.perform('default')

        expect(job['args'].first['tenant_id']).to eq(2)
      end

      context 'with partition_index for positional args' do
        before do
          Resque::FairShare.configure do |config|
            config.dequeue_strategy = :legacy_scan
            config.partition_key = :tenant_id
            config.partition_index = 0
            config.scan_size = 100
          end
        end

        it 'extracts partition from a positional argument' do
          Resque.push('default', class: 'JobA', args: [10, 'payload_a'])
          Resque.push('default', class: 'JobB', args: [20, 'payload_b'])

          Resque.redis.set('fair_share:default:10:in_flight', 5)
          Resque.redis.set('fair_share:default:20:in_flight', 0)

          job = described_class.perform('default')

          expect(job['args'].first).to eq(20)
        end

        it 'prefers hash-key extraction over positional when both are present' do
          Resque.push('default', class: 'JobA', args: [99, { 'tenant_id' => 10 }])
          Resque.push('default', class: 'JobB', args: [99, { 'tenant_id' => 20 }])

          Resque.redis.set('fair_share:default:10:in_flight', 5)
          Resque.redis.set('fair_share:default:20:in_flight', 0)

          job = described_class.perform('default')

          expect(job['args'].last['tenant_id']).to eq(20)
        end

        it 'returns nil when all positional partitions are at max' do
          Resque::FairShare.configure do |config|
            config.dequeue_strategy = :legacy_scan
            config.partition_key = :tenant_id
            config.partition_index = 0
            config.max_in_flight = 2
          end

          Resque.push('default', class: 'JobA', args: [10, 'data'])

          Resque.redis.set('fair_share:default:10:in_flight', 2)

          job = described_class.perform('default')

          expect(job).to be_nil
        end
      end
    end
  end
end
