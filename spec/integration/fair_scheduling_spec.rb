RSpec.describe 'Fair share scheduling integration' do
  before do
    Resque::FairShare.configure do |config|
      config.partition_key = :account_id
      config.max_in_flight = 10
      config.scan_size = 100
    end

    stub_const('ProcessRecordsJob', Class.new do
      extend Resque::Plugins::FairShare

      @queue = :processing

      def self.perform(params); end
    end)
  end

  describe 'hook lifecycle via enqueue and perform' do
    it 'increments pending on enqueue' do
      Resque.enqueue(ProcessRecordsJob, account_id: 1, record_id: 0)

      expect(Resque.redis.get('fair_share:processing:1:pending')).to eq('1')
    end

    it 'transitions counters through the full job lifecycle' do
      Resque.enqueue(ProcessRecordsJob, account_id: 1, record_id: 0)

      expect(Resque.redis.get('fair_share:processing:1:pending')).to eq('1')
      expect(Resque.redis.get('fair_share:processing:1:in_flight')).to be_nil

      job = Resque::Job.reserve('processing')
      job.perform

      expect(Resque.redis.get('fair_share:processing:1:pending')).to eq('0')
      expect(Resque.redis.get('fair_share:processing:1:in_flight')).to eq('0')
    end

    it 'decrements in_flight on failure' do
      stub_const('FailingJob', Class.new do
        extend Resque::Plugins::FairShare

        @queue = :processing

        def self.perform(_params)
          raise 'boom'
        end
      end)

      Resque.enqueue(FailingJob, account_id: 1, record_id: 0)

      job = Resque::Job.reserve('processing')
      begin
        job.perform
      rescue StandardError
        nil
      end

      expect(Resque.redis.get('fair_share:processing:1:in_flight')).to eq('0')
    end

    it 'tracks multiple partitions independently' do
      Resque.enqueue(ProcessRecordsJob, account_id: 1, record_id: 0)
      Resque.enqueue(ProcessRecordsJob, account_id: 2, record_id: 0)
      Resque.enqueue(ProcessRecordsJob, account_id: 1, record_id: 1)

      expect(Resque.redis.get('fair_share:processing:1:pending')).to eq('2')
      expect(Resque.redis.get('fair_share:processing:2:pending')).to eq('1')
    end
  end
end
