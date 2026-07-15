RSpec.describe 'fair_share_on DSL' do
  describe 'with a symbol key' do
    let(:job_class) do
      Class.new do
        extend Resque::Plugins::FairShare

        @queue = :default
        fair_share_on :org_id

        def self.perform(params); end
      end
    end

    it 'uses the job-level key over global config' do
      Resque::FairShare.configure do |config|
        config.partition_key = :account_id
      end

      job_class.after_enqueue_fair_share(org_id: 7, account_id: 99)

      expect(Resque.redis.get('fair_share:default:7:pending')).to eq('1')
      expect(Resque.redis.get('fair_share:default:99:pending')).to be_nil
    end
  end

  describe 'with a block' do
    let(:job_class) do
      Class.new do
        extend Resque::Plugins::FairShare

        @queue = :default
        fair_share_on { |args| args[1] }

        def self.perform(name, tenant_id, data); end
      end
    end

    it 'uses the block to extract the partition value' do
      job_class.after_enqueue_fair_share('some_name', 42, 'payload')

      expect(Resque.redis.get('fair_share:default:42:pending')).to eq('1')
    end
  end

  describe 'with string keys after JSON round-trip' do
    let(:job_class) do
      Class.new do
        extend Resque::Plugins::FairShare

        @queue = :default
        fair_share_on :tenant_id

        def self.perform(params); end
      end
    end

    it 'finds the key regardless of string or symbol' do
      job_class.after_enqueue_fair_share('tenant_id' => 55, 'data' => 'x')

      expect(Resque.redis.get('fair_share:default:55:pending')).to eq('1')
    end
  end

  describe 'fallback to global config' do
    let(:job_class) do
      Class.new do
        extend Resque::Plugins::FairShare

        @queue = :default

        def self.perform(params); end
      end
    end

    it 'uses config.partition_key when no job-level DSL is set' do
      Resque::FairShare.configure do |config|
        config.partition_key = :team_id
      end

      job_class.after_enqueue_fair_share(team_id: 3)

      expect(Resque.redis.get('fair_share:default:3:pending')).to eq('1')
    end
  end
end
