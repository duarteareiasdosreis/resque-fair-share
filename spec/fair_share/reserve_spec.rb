RSpec.describe Resque::FairShare::Reserve do
  before do
    Resque::FairShare.configure do |config|
      config.partition_key = :tenant_id
    end
  end

  def push_job(queue, partition_value, job_class = 'MyJob')
    job_json = Resque.encode('class' => job_class, 'args' => [{ 'tenant_id' => partition_value }])
    namespace = Resque.redis.namespace

    Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
    Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{partition_value}", job_json)
    Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, partition_value.to_s)
  end

  def set_in_flight(queue, partition_value, count)
    namespace = Resque.redis.namespace
    Resque.redis.set("fair_share:#{queue}:#{partition_value}:in_flight", count)
    Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", count, partition_value.to_s)
  end

  describe '.perform' do
    it 'returns a Resque::Job using fair dequeue' do
      push_job('default', 1)
      push_job('default', 2)
      set_in_flight('default', 1, 5)
      set_in_flight('default', 2, 0)

      job = Resque::Job.reserve('default')

      expect(job).to be_a(Resque::Job)
      expect(job.payload['args'].first['tenant_id']).to eq(2)
    end

    it 'returns nil when queue is empty' do
      job = Resque::Job.reserve('default')
      expect(job).to be_nil
    end

    context 'with a non-fair-share queue' do
      it 'falls back to standard LPOP when no partitions are registered' do
        Resque.push('vanilla', class: 'PlainJob', args: [{ 'data' => 'hello' }])

        job = Resque::Job.reserve('vanilla')

        expect(job).to be_a(Resque::Job)
        expect(job.payload['class']).to eq('PlainJob')
      end

      it 'processes multiple jobs in FIFO order' do
        Resque.push('vanilla', class: 'PlainJob', args: [{ 'order' => 1 }])
        Resque.push('vanilla', class: 'PlainJob', args: [{ 'order' => 2 }])

        job1 = Resque::Job.reserve('vanilla')
        job2 = Resque::Job.reserve('vanilla')

        expect(job1.payload['args'].first['order']).to eq(1)
        expect(job2.payload['args'].first['order']).to eq(2)
      end
    end

    context 'when all fair-share partitions are saturated' do
      it 'returns nil without falling through to LPOP' do
        Resque::FairShare.configure do |config|
          config.partition_key = :tenant_id
          config.max_in_flight = 2
        end

        push_job('default', 1)
        set_in_flight('default', 1, 2)

        job = Resque::Job.reserve('default')

        expect(job).to be_nil
        expect(Resque.size(:default)).to eq(1)
      end
    end
  end
end
