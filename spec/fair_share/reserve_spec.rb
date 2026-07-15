RSpec.describe Resque::FairShare::Reserve do
  before do
    Resque::FairShare.configure do |config|
      config.partition_key = :tenant_id
    end
  end

  describe '.perform' do
    it 'returns a Resque::Job using fair dequeue' do
      Resque.push('default', class: 'MyJob', args: [{ 'tenant_id' => 1 }])
      Resque.push('default', class: 'MyJob', args: [{ 'tenant_id' => 2 }])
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
