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
    Resque.redis.redis.sadd("#{namespace}:fair_share:#{queue}:partitions", partition_value.to_s)
  end

  describe '.perform' do
    it 'returns a Resque::Job using fair dequeue' do
      push_job('default', 1)
      push_job('default', 2)
      Resque.redis.set('fair_share:default:1:in_flight', 5)
      Resque.redis.set('fair_share:default:2:in_flight', 0)

      job = Resque::Job.reserve('default')

      expect(job).to be_a(Resque::Job)
      expect(job.payload['args'].first['tenant_id']).to eq(2)
    end

    it 'returns nil when queue is empty' do
      job = Resque::Job.reserve('default')
      expect(job).to be_nil
    end
  end
end
