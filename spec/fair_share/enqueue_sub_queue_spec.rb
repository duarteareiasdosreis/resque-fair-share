RSpec.describe 'Sub-queue enqueue integration' do
  before do
    Resque::FairShare.configure do |config|
      config.dequeue_strategy = :sub_queues
      config.partition_key = :account_id
    end

    stub_const('TestJob', Class.new do
      extend Resque::Plugins::FairShare

      @queue = :default

      def self.perform(params); end
    end)
  end

  describe 'after_enqueue_fair_share' do
    it 'writes job to the partition sub-queue' do
      Resque.enqueue(TestJob, account_id: 42, data: 'hello')

      namespace = Resque.redis.namespace
      sub_key = "#{namespace}:fair_share:default:sub:42"
      items = Resque.redis.redis.lrange(sub_key, 0, -1)

      expect(items.size).to eq(1)
      payload = JSON.parse(items.first)
      expect(payload['args'].first['account_id']).to eq(42)
    end

    it 'registers the partition in the active partitions set' do
      Resque.enqueue(TestJob, account_id: 42, data: 'hello')

      namespace = Resque.redis.namespace
      partitions_key = "#{namespace}:fair_share:default:partitions"
      members = Resque.redis.redis.zrange(partitions_key, 0, -1)

      expect(members).to include('42')
    end

    it 'tracks multiple partitions independently' do
      Resque.enqueue(TestJob, account_id: 1, data: 'a')
      Resque.enqueue(TestJob, account_id: 2, data: 'b')
      Resque.enqueue(TestJob, account_id: 1, data: 'c')

      namespace = Resque.redis.namespace
      sub_one = Resque.redis.redis.llen("#{namespace}:fair_share:default:sub:1")
      sub_two = Resque.redis.redis.llen("#{namespace}:fair_share:default:sub:2")
      members = Resque.redis.redis.zrange("#{namespace}:fair_share:default:partitions", 0, -1)

      expect(sub_one).to eq(2)
      expect(sub_two).to eq(1)
      expect(members).to contain_exactly('1', '2')
    end

    it 'still writes to the main Resque queue' do
      Resque.enqueue(TestJob, account_id: 42, data: 'hello')

      size = Resque.size(:default)
      expect(size).to eq(1)
    end
  end

  context 'with block-form partition extraction' do
    before do
      stub_const('BlockJob', Class.new do
        extend Resque::Plugins::FairShare

        @queue = :default
        fair_share_on { |args| args[0] }

        def self.perform(tenant_id, data); end
      end)
    end

    it 'routes to sub-queue using the block-resolved partition value' do
      Resque.enqueue(BlockJob, 'tenant_99', 'some_data')

      namespace = Resque.redis.namespace
      sub_key = "#{namespace}:fair_share:default:sub:tenant_99"
      items = Resque.redis.redis.lrange(sub_key, 0, -1)

      expect(items.size).to eq(1)
    end
  end

  context 'with legacy_scan strategy' do
    before do
      Resque::FairShare.configure do |config|
        config.dequeue_strategy = :legacy_scan
        config.partition_key = :account_id
      end
    end

    it 'does not write to sub-queues' do
      Resque.enqueue(TestJob, account_id: 42, data: 'hello')

      namespace = Resque.redis.namespace
      sub_key = "#{namespace}:fair_share:default:sub:42"
      items = Resque.redis.redis.lrange(sub_key, 0, -1)

      expect(items).to be_empty
    end
  end
end
