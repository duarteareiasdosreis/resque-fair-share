require 'spec_helper'
require 'benchmark'
require 'resque/fair_share/dequeue'

RSpec.describe 'Dequeue Lua script performance', :benchmark do
  def populate_queue_legacy(queue, count, num_partitions)
    count.times do |i|
      partition_id = (i % num_partitions) + 1
      Resque.push(queue, 'class' => 'BenchJob', 'args' => [{ 'account_id' => partition_id }])
    end
  end

  def populate_queue_sub_queues(queue, count, num_partitions)
    namespace = Resque.redis.namespace
    count.times do |i|
      partition_id = (i % num_partitions) + 1
      job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => partition_id }])

      Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
      Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{partition_id}", job_json)
      Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, partition_id.to_s)
    end
  end

  def set_in_flight(queue, partition_id, count)
    namespace = Resque.redis.namespace
    key = "#{namespace}:fair_share:#{queue}:#{partition_id}:in_flight"
    Resque.redis.redis.set(key, count)
    # Update ZSET score to match (dequeue v2 uses ZSET score for selection)
    Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", count, partition_id.to_s)
  end

  def average_dequeue_time(queue, iterations)
    times = iterations.times.map do
      elapsed = Benchmark.measure { Resque::FairShare::Dequeue.perform(queue) }.real
      partition_id = rand(1..100)
      job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => partition_id }])
      namespace = Resque.redis.namespace
      Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
      if Resque::FairShare.configuration.dequeue_strategy == :sub_queues
        Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{partition_id}", job_json)
        Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, partition_id.to_s)
      end
      elapsed
    end
    times.sum / times.size
  end

  context 'with sub_queues strategy' do
    before do
      Resque::FairShare.configure do |config|
        config.dequeue_strategy = :sub_queues
        config.partition_key = :account_id
        config.max_in_flight = 50
      end
    end

    describe '100 items, 1 partition (FIFO-equivalent)' do
      let(:queue) { 'bench_sq_fifo' }

      before { populate_queue_sub_queues(queue, 100, 1) }

      it 'dequeues in under 10ms on average' do
        avg = average_dequeue_time(queue, 50)
        expect(avg).to be < 0.010
      end
    end

    describe '1000 items, 10 partitions' do
      let(:queue) { 'bench_sq_medium' }

      before { populate_queue_sub_queues(queue, 1000, 10) }

      it 'dequeues in under 10ms on average' do
        avg = average_dequeue_time(queue, 30)
        expect(avg).to be < 0.010
      end
    end

    describe '10000 items, 100 partitions (dominant tenant: 90% from partition 1)' do
      let(:queue) { 'bench_sq_dominant' }

      before do
        namespace = Resque.redis.namespace
        9000.times do
          job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => 1 }])
          Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:1", job_json)
          Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, '1')
        end

        1000.times do |i|
          pid = (i % 99) + 2
          job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => pid }])
          Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{pid}", job_json)
          Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, pid.to_s)
        end

        set_in_flight(queue, 1, 20)
      end

      it 'dequeues in under 10ms (partition selection is O(k), not O(queue_size))' do
        avg = average_dequeue_time(queue, 20)
        expect(avg).to be < 0.010
      end
    end

    describe '1000 items, 95% of partitions saturated' do
      let(:queue) { 'bench_sq_worst' }

      before do
        populate_queue_sub_queues(queue, 1000, 100)
        (1..95).each { |pid| set_in_flight(queue, pid, 50) }
      end

      it 'dequeues in under 10ms despite scanning past saturated partitions' do
        avg = average_dequeue_time(queue, 30)
        expect(avg).to be < 0.010
      end
    end
  end

  context 'with legacy_scan strategy' do
    before do
      Resque::FairShare.configure do |config|
        config.dequeue_strategy = :legacy_scan
        config.partition_key = :account_id
        config.max_in_flight = 50
      end
    end

    describe 'baseline: 100 items, 1 partition (FIFO-equivalent)' do
      let(:queue) { 'bench_fifo' }
      let(:iterations) { 50 }

      before do
        Resque::FairShare.configure do |config|
          config.dequeue_strategy = :legacy_scan
          config.partition_key = :account_id
          config.scan_size = 100
          config.max_in_flight = 50
        end
        populate_queue_legacy(queue, 100, 1)
      end

      it 'dequeues in under 10ms on average' do
        avg = average_dequeue_time(queue, iterations)
        expect(avg).to be < 0.010
      end
    end

    describe '1000 items, 10 partitions' do
      let(:queue) { 'bench_medium' }
      let(:iterations) { 30 }

      before do
        Resque::FairShare.configure do |config|
          config.dequeue_strategy = :legacy_scan
          config.partition_key = :account_id
          config.scan_size = 1000
          config.max_in_flight = 50
        end
        populate_queue_legacy(queue, 1000, 10)
      end

      it 'dequeues in under 50ms on average' do
        avg = average_dequeue_time(queue, iterations)
        expect(avg).to be < 0.050
      end
    end

    describe '5000 items, 100 partitions' do
      let(:queue) { 'bench_large' }
      let(:iterations) { 20 }

      before do
        Resque::FairShare.configure do |config|
          config.dequeue_strategy = :legacy_scan
          config.partition_key = :account_id
          config.scan_size = 5000
          config.max_in_flight = 50
        end
        populate_queue_legacy(queue, 5000, 100)
      end

      it 'dequeues in under 200ms on average' do
        avg = average_dequeue_time(queue, iterations)
        expect(avg).to be < 0.200
      end
    end

    describe 'worst case: 1000 items, most partitions at max_in_flight' do
      let(:queue) { 'bench_worst' }
      let(:iterations) { 30 }
      let(:num_partitions) { 100 }

      before do
        Resque::FairShare.configure do |config|
          config.dequeue_strategy = :legacy_scan
          config.partition_key = :account_id
          config.scan_size = 1000
          config.max_in_flight = 50
        end
        populate_queue_legacy(queue, 1000, num_partitions)

        (1..95).each do |partition_id|
          set_in_flight(queue, partition_id, 50)
        end
      end

      it 'dequeues in under 50ms on average despite scanning past saturated partitions' do
        avg = average_dequeue_time(queue, iterations)
        expect(avg).to be < 0.050
      end
    end
  end
end
