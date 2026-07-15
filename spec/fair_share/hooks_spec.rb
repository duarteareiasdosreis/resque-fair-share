RSpec.describe Resque::Plugins::FairShare do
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
    end
  end

  describe 'after_enqueue_fair_share' do
    it 'increments the pending counter for the partition' do
      job_class.after_enqueue_fair_share(tenant_id: 42, data: 'some_data')

      count = Resque.redis.get('fair_share:default:42:pending')
      expect(count).to eq('1')
    end

    it 'increments on each enqueue' do
      2.times { job_class.after_enqueue_fair_share(tenant_id: 42, data: 'some_data') }

      count = Resque.redis.get('fair_share:default:42:pending')
      expect(count).to eq('2')
    end
  end

  describe 'before_perform_fair_share' do
    it 'increases the in flight counter and decrements the pending counter' do
      job_class.after_enqueue_fair_share(tenant_id: 42, data: 'some_data')

      pending_count_before = Resque.redis.get('fair_share:default:42:pending')
      expect(pending_count_before).to eq('1')

      in_flight_count_before = Resque.redis.get('fair_share:default:42:in_flight')
      expect(in_flight_count_before).to be_nil

      job_class.before_perform_fair_share(tenant_id: 42, data: 'some_data')

      pending_count_after = Resque.redis.get('fair_share:default:42:pending')
      expect(pending_count_after).to eq('0')
      in_flight_count_after = Resque.redis.get('fair_share:default:42:in_flight')
      expect(in_flight_count_after).to eq('1')
    end
  end

  describe 'after_perform_fair_share' do
    it 'decreases the in flight counter' do
      job_class.after_enqueue_fair_share(tenant_id: 42, data: 'some_data')
      job_class.before_perform_fair_share(tenant_id: 42, data: 'some_data')

      in_flight_count_before = Resque.redis.get('fair_share:default:42:in_flight')
      expect(in_flight_count_before).to eq('1')

      job_class.after_perform_fair_share(tenant_id: 42, data: 'some_data')
      in_flight_count_after = Resque.redis.get('fair_share:default:42:in_flight')
      expect(in_flight_count_after).to eq('0')
    end
  end

  describe 'on_failure_fair_share' do
    it 'decreases the in flight counter' do
      job_class.after_enqueue_fair_share(tenant_id: 42, data: 'some_data')
      job_class.before_perform_fair_share(tenant_id: 42, data: 'some_data')

      in_flight_count_before = Resque.redis.get('fair_share:default:42:in_flight')
      expect(in_flight_count_before).to eq('1')

      job_class.on_failure_fair_share(StandardError.new('test error'), tenant_id: 42, data: 'some_data')
      in_flight_count_after = Resque.redis.get('fair_share:default:42:in_flight')
      expect(in_flight_count_after).to eq('0')
    end
  end

  describe 'max in-flight enforcement' do
    before do
      Resque::FairShare.configure do |config|
        config.max_in_flight = 3
        config.partition_key = :tenant_id
      end
    end

    it 're-enqueues and skips when at max in-flight' do
      Resque.redis.set('fair_share:default:42:in_flight', 3)

      expect do
        job_class.before_perform_fair_share(tenant_id: 42, data: 'some_data')
      end.to raise_error(Resque::Job::DontPerform)

      # Check the job was re-enqueued
      re_enqueued_job = Resque.pop(:default)
      expect(re_enqueued_job).not_to be_nil
      expect(re_enqueued_job['class']).to eq(job_class.to_s)
    end

    it 'does not re-enqueue when below max in-flight' do
      Resque.redis.set('fair_share:default:42:in_flight', 2)

      expect do
        job_class.before_perform_fair_share(tenant_id: 42, data: 'some_data')
      end.not_to raise_error
    end
  end
end
