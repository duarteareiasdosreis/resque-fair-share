require 'spec_helper'
require 'benchmark'
require 'resque/fair_share/dequeue'

RSpec.describe 'Dequeue Lua script performance', :benchmark do
  def populate_queue(queue, count, num_partitions)
    count.times do |i|
      partition_id = (i % num_partitions) + 1
      Resque.push(queue, 'class' => 'BenchJob', 'args' => [{ 'account_id' => partition_id }])
    end
  end

  def set_in_flight(queue, partition_id, count)
    key = "resque:fair_share:#{queue}:#{partition_id}:in_flight"
    Resque.redis.redis.set(key, count)
  end

  def average_dequeue_time(queue, iterations)
    times = iterations.times.map do
      elapsed = Benchmark.measure { Resque::FairShare::Dequeue.perform(queue) }.real
      # Re-populate a single item so the queue doesn't empty out
      partition_id = rand(1..100)
      Resque.push(queue, 'class' => 'BenchJob', 'args' => [{ 'account_id' => partition_id }])
      elapsed
    end
    times.sum / times.size
  end

  before do
    Resque::FairShare.configure do |config|
      config.partition_key = :account_id
      config.max_in_flight = 50
    end
  end

  describe 'baseline: 100 items, 1 partition (FIFO-equivalent)' do
    let(:queue) { 'bench_fifo' }
    let(:iterations) { 50 }

    before do
      Resque::FairShare.configure do |config|
        config.partition_key = :account_id
        config.scan_size = 100
        config.max_in_flight = 50
      end
      populate_queue(queue, 100, 1)
    end

    it 'dequeues in under 10ms on average' do
      avg = average_dequeue_time(queue, iterations)
      puts "  [BENCH] 100 items / 1 partition: avg=#{(avg * 1000).round(3)}ms"
      expect(avg).to be < 0.010
    end
  end

  describe '1000 items, 10 partitions' do
    let(:queue) { 'bench_medium' }
    let(:iterations) { 30 }

    before do
      Resque::FairShare.configure do |config|
        config.partition_key = :account_id
        config.scan_size = 1000
        config.max_in_flight = 50
      end
      populate_queue(queue, 1000, 10)
    end

    it 'dequeues in under 50ms on average' do
      avg = average_dequeue_time(queue, iterations)
      puts "  [BENCH] 1000 items / 10 partitions: avg=#{(avg * 1000).round(3)}ms"
      expect(avg).to be < 0.050
    end
  end

  describe '5000 items, 100 partitions' do
    let(:queue) { 'bench_large' }
    let(:iterations) { 20 }

    before do
      Resque::FairShare.configure do |config|
        config.partition_key = :account_id
        config.scan_size = 5000
        config.max_in_flight = 50
      end
      populate_queue(queue, 5000, 100)
    end

    it 'dequeues in under 200ms on average' do
      avg = average_dequeue_time(queue, iterations)
      puts "  [BENCH] 5000 items / 100 partitions: avg=#{(avg * 1000).round(3)}ms"
      expect(avg).to be < 0.200
    end
  end

  describe 'worst case: 1000 items, most partitions at max_in_flight' do
    let(:queue) { 'bench_worst' }
    let(:iterations) { 30 }
    let(:num_partitions) { 100 }

    before do
      Resque::FairShare.configure do |config|
        config.partition_key = :account_id
        config.scan_size = 1000
        config.max_in_flight = 50
      end
      populate_queue(queue, 1000, num_partitions)

      # Set 95 out of 100 partitions to max_in_flight so the script must
      # scan past many ineligible jobs before finding a viable candidate.
      (1..95).each do |partition_id|
        set_in_flight(queue, partition_id, 50)
      end
      # Partitions 96-100 remain at 0, so something is still dequeue-able
    end

    it 'dequeues in under 50ms on average despite scanning past saturated partitions' do
      avg = average_dequeue_time(queue, iterations)
      puts "  [BENCH] 1000 items / 100 partitions (95 saturated): avg=#{(avg * 1000).round(3)}ms"
      expect(avg).to be < 0.050
    end
  end
end
