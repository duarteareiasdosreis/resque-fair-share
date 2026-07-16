RSpec.describe 'Sub-queue dequeue strategy' do
  before do
    Resque::FairShare.configure do |config|
      config.dequeue_strategy = :sub_queues
      config.partition_key = :account_id
      config.max_in_flight = 50
    end

    stub_const('FairJob', Class.new do
      extend Resque::Plugins::FairShare

      @queue = :work

      def self.perform(params); end
    end)
  end

  def set_in_flight(queue, partition_value, count)
    namespace = Resque.redis.namespace
    Resque.redis.set("fair_share:#{queue}:#{partition_value}:in_flight", count)
    Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", count, partition_value.to_s)
  end

  describe 'partition fairness' do
    it 'picks the partition with lowest in-flight regardless of queue order' do
      20.times { Resque.enqueue(FairJob, account_id: 1, i: rand) }
      Resque.enqueue(FairJob, account_id: 2, i: rand)

      set_in_flight('work', 1, 10)
      set_in_flight('work', 2, 0)

      job = Resque::Job.reserve('work')
      expect(job.payload['args'].first['account_id']).to eq(2)
    end

    it 'drains the underserved partition before touching the dominant one' do
      10.times { Resque.enqueue(FairJob, account_id: 1, i: rand) }
      3.times { Resque.enqueue(FairJob, account_id: 2, i: rand) }

      set_in_flight('work', 1, 5)
      set_in_flight('work', 2, 0)

      # First 3 dequeues should all be from partition 2 (lower in_flight)
      3.times do
        job = Resque::Job.reserve('work')
        expect(job.payload['args'].first['account_id']).to eq(2)
      end

      # Now partition 2's sub-queue is empty, next dequeue picks partition 1
      job = Resque::Job.reserve('work')
      expect(job.payload['args'].first['account_id']).to eq(1)
    end
  end

  describe 'main queue consistency' do
    it 'removes the dequeued item from the main Resque queue' do
      Resque.enqueue(FairJob, account_id: 1, data: 'x')
      Resque.enqueue(FairJob, account_id: 2, data: 'y')

      expect(Resque.size(:work)).to eq(2)

      Resque::Job.reserve('work')

      expect(Resque.size(:work)).to eq(1)
    end
  end

  describe 'partition registry cleanup' do
    it 'removes partition from registry when its sub-queue is fully drained' do
      Resque.enqueue(FairJob, account_id: 1, data: 'only_one')

      Resque::Job.reserve('work')

      namespace = Resque.redis.namespace
      members = Resque.redis.redis.zrange("#{namespace}:fair_share:work:partitions", 0, -1)
      expect(members).not_to include('1')
    end

    it 'keeps partition in registry while it has remaining jobs' do
      Resque.enqueue(FairJob, account_id: 1, data: 'first')
      Resque.enqueue(FairJob, account_id: 1, data: 'second')

      Resque::Job.reserve('work')

      namespace = Resque.redis.namespace
      members = Resque.redis.redis.zrange("#{namespace}:fair_share:work:partitions", 0, -1)
      expect(members).to include('1')
    end
  end

  describe 'saturation handling' do
    it 'returns nil when all partitions are at max_in_flight' do
      Resque::FairShare.configure do |config|
        config.dequeue_strategy = :sub_queues
        config.partition_key = :account_id
        config.max_in_flight = 5
      end

      Resque.enqueue(FairJob, account_id: 1, data: 'a')
      Resque.enqueue(FairJob, account_id: 2, data: 'b')

      set_in_flight('work', 1, 5)
      set_in_flight('work', 2, 5)

      job = Resque::Job.reserve('work')
      expect(job).to be_nil
    end

    it 'skips saturated partitions and picks eligible ones' do
      Resque::FairShare.configure do |config|
        config.dequeue_strategy = :sub_queues
        config.partition_key = :account_id
        config.max_in_flight = 5
      end

      Resque.enqueue(FairJob, account_id: 1, data: 'a')
      Resque.enqueue(FairJob, account_id: 2, data: 'b')

      set_in_flight('work', 1, 5)
      set_in_flight('work', 2, 1)

      job = Resque::Job.reserve('work')
      expect(job.payload['args'].first['account_id']).to eq(2)
    end
  end

  describe 'full lifecycle' do
    it 'enqueue -> reserve -> perform maintains correct counters' do
      Resque.enqueue(FairJob, account_id: 7, data: 'lifecycle')

      expect(Resque.redis.get('fair_share:work:7:pending')).to eq('1')

      job = Resque::Job.reserve('work')
      expect(job).not_to be_nil

      job.perform

      expect(Resque.redis.get('fair_share:work:7:pending')).to eq('0')
      expect(Resque.redis.get('fair_share:work:7:in_flight')).to eq('0')
    end
  end
end
