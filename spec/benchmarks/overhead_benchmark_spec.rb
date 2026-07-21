require 'spec_helper'
require 'benchmark'
require 'resque/fair_share/dequeue'

class FairShareBenchJob
  extend Resque::Plugins::FairShare

  @queue = :bench
  fair_share_on :account_id
  def self.perform(params); end
end

RSpec.describe 'Fair-share overhead vs plain Resque', :benchmark do
  def plain_enqueue(queue, partition_id)
    Resque.push(queue, 'class' => 'BenchJob', 'args' => [{ 'account_id' => partition_id }])
  end

  def fair_share_enqueue(queue, partition_id)
    FairShareBenchJob.instance_variable_set(:@queue, queue.to_sym)
    Resque.enqueue(FairShareBenchJob, account_id: partition_id)
  end

  def plain_dequeue(queue)
    Resque.pop(queue)
  end

  def fair_share_dequeue(queue)
    Resque::FairShare::Dequeue.perform(queue)
  end

  def measure_enqueue_overhead(queue, num_jobs, num_partitions, label:)
    partition_ids = (1..num_partitions).to_a

    # Plain Resque enqueue
    plain_times = num_jobs.times.map do |i|
      pid = partition_ids[i % num_partitions]
      Benchmark.measure { plain_enqueue("plain_#{queue}", pid) }.real
    end

    # Fair-share enqueue
    fair_times = num_jobs.times.map do |i|
      pid = partition_ids[i % num_partitions]
      Benchmark.measure { fair_share_enqueue(queue, pid) }.real
    end

    plain_avg = (plain_times.sum / plain_times.size * 1000).round(3)
    fair_avg = (fair_times.sum / fair_times.size * 1000).round(3)
    plain_p99 = (plain_times.sort[(plain_times.size * 0.99).to_i] * 1000).round(3)
    fair_p99 = (fair_times.sort[(fair_times.size * 0.99).to_i] * 1000).round(3)
    overhead_pct = ((fair_avg - plain_avg) / plain_avg * 100).round(1)

    {
      label: label,
      plain_avg_ms: plain_avg,
      fair_avg_ms: fair_avg,
      plain_p99_ms: plain_p99,
      fair_p99_ms: fair_p99,
      overhead_pct: overhead_pct
    }
  end

  def measure_dequeue_overhead(queue, num_jobs, num_partitions, label:, pre_populate: true)
    namespace = Resque.redis.namespace

    if pre_populate
      num_jobs.times do |i|
        pid = (i % num_partitions) + 1
        job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => pid }])

        # Plain queue
        Resque.redis.redis.rpush("#{namespace}:queue:plain_#{queue}", job_json)

        # Fair-share queue (dual-write)
        Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
        Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{pid}", job_json)
        Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, pid.to_s)
      end
    end

    iterations = [num_jobs, 200].min

    # Plain dequeue
    plain_times = iterations.times.map do
      Benchmark.measure { plain_dequeue("plain_#{queue}") }.real
    end

    # Fair-share dequeue
    fair_times = iterations.times.map do
      Benchmark.measure { fair_share_dequeue(queue) }.real
    end

    plain_avg = (plain_times.sum / plain_times.size * 1000).round(3)
    fair_avg = (fair_times.sum / fair_times.size * 1000).round(3)
    plain_p50 = (plain_times.sort[(plain_times.size * 0.5).to_i] * 1000).round(3)
    fair_p50 = (fair_times.sort[(fair_times.size * 0.5).to_i] * 1000).round(3)
    plain_p99 = (plain_times.sort[(plain_times.size * 0.99).to_i] * 1000).round(3)
    fair_p99 = (fair_times.sort[(fair_times.size * 0.99).to_i] * 1000).round(3)
    overhead_pct = ((fair_avg - plain_avg) / [plain_avg, 0.001].max * 100).round(1)

    {
      label: label,
      plain_avg_ms: plain_avg,
      fair_avg_ms: fair_avg,
      plain_p50_ms: plain_p50,
      fair_p50_ms: fair_p50,
      plain_p99_ms: plain_p99,
      fair_p99_ms: fair_p99,
      overhead_pct: overhead_pct
    }
  end

  def measure_memory_overhead(queue, num_jobs, num_partitions)
    namespace = Resque.redis.namespace

    # Populate plain queue
    num_jobs.times do |i|
      pid = (i % num_partitions) + 1
      job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => pid }])
      Resque.redis.redis.rpush("#{namespace}:queue:plain_#{queue}", job_json)
    end

    plain_memory = Resque.redis.redis.call('MEMORY', 'USAGE', "#{namespace}:queue:plain_#{queue}") || 0

    # Populate fair-share queue (main + sub-queues + ZSET + counters)
    num_jobs.times do |i|
      pid = (i % num_partitions) + 1
      job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => pid }])
      Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
      Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{pid}", job_json)
      Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, pid.to_s)
    end
    num_partitions.times do |i|
      pid = i + 1
      Resque.redis.redis.set("#{namespace}:fair_share:#{queue}:#{pid}:pending", num_jobs / num_partitions)
      Resque.redis.redis.set("#{namespace}:fair_share:#{queue}:#{pid}:in_flight", 0)
    end

    # Sum all fair-share keys
    fair_memory = 0
    fair_memory += Resque.redis.redis.call('MEMORY', 'USAGE', "#{namespace}:queue:#{queue}") || 0
    fair_memory += Resque.redis.redis.call('MEMORY', 'USAGE', "#{namespace}:fair_share:#{queue}:partitions") || 0
    num_partitions.times do |i|
      pid = i + 1
      sub_key = "#{namespace}:fair_share:#{queue}:sub:#{pid}"
      pending_key = "#{namespace}:fair_share:#{queue}:#{pid}:pending"
      in_flight_key = "#{namespace}:fair_share:#{queue}:#{pid}:in_flight"
      fair_memory += Resque.redis.redis.call('MEMORY', 'USAGE', sub_key) || 0
      fair_memory += Resque.redis.redis.call('MEMORY', 'USAGE', pending_key) || 0
      fair_memory += Resque.redis.redis.call('MEMORY', 'USAGE', in_flight_key) || 0
    end

    {
      plain_bytes: plain_memory,
      fair_bytes: fair_memory,
      overhead_bytes: fair_memory - plain_memory,
      overhead_ratio: (fair_memory.to_f / [plain_memory, 1].max).round(2)
    }
  end

  before do
    Resque::FairShare.configure do |config|
      config.dequeue_strategy = :sub_queues
      config.partition_key = :account_id
      config.max_in_flight = 50
    end
  end

  # ---------- ENQUEUE OVERHEAD ----------

  describe 'enqueue overhead' do
    [
      { jobs: 500, partitions: 1, label: '500 jobs / 1 tenant' },
      { jobs: 500, partitions: 10, label: '500 jobs / 10 tenants' },
      { jobs: 500, partitions: 100, label: '500 jobs / 100 tenants' },
      { jobs: 1000, partitions: 500, label: '1000 jobs / 500 tenants' }
    ].each do |scenario|
      it "measures overhead: #{scenario[:label]}" do
        queue = "enq_#{scenario[:partitions]}"

        result = measure_enqueue_overhead(
          queue, scenario[:jobs], scenario[:partitions],
          label: scenario[:label]
        )

        puts "\n  ENQUEUE | #{result[:label]}"
        puts "    Plain Resque:   avg=#{result[:plain_avg_ms]}ms  p99=#{result[:plain_p99_ms]}ms"
        puts "    Fair-share:     avg=#{result[:fair_avg_ms]}ms  p99=#{result[:fair_p99_ms]}ms"
        puts "    Overhead:       #{result[:overhead_pct]}%"

        # Sanity: fair-share enqueue should be < 10ms
        expect(result[:fair_avg_ms]).to be < 10.0
      end
    end
  end

  # ---------- DEQUEUE OVERHEAD ----------

  describe 'dequeue overhead' do
    [
      { jobs: 1000, partitions: 1, label: '1k jobs / 1 tenant (FIFO-equivalent)' },
      { jobs: 1000, partitions: 10, label: '1k jobs / 10 tenants' },
      { jobs: 1000, partitions: 100, label: '1k jobs / 100 tenants' },
      { jobs: 10_000, partitions: 10, label: '10k jobs / 10 tenants' },
      { jobs: 10_000, partitions: 100, label: '10k jobs / 100 tenants' },
      { jobs: 10_000, partitions: 1000, label: '10k jobs / 1000 tenants' },
      { jobs: 100_000, partitions: 100, label: '100k jobs / 100 tenants' },
      { jobs: 100_000, partitions: 1000, label: '100k jobs / 1000 tenants' }
    ].each do |scenario|
      it "measures overhead: #{scenario[:label]}" do
        queue = "deq_#{scenario[:jobs]}_#{scenario[:partitions]}"

        result = measure_dequeue_overhead(
          queue, scenario[:jobs], scenario[:partitions],
          label: scenario[:label]
        )

        puts "\n  DEQUEUE | #{result[:label]}"
        puts "    Plain Resque:   avg=#{result[:plain_avg_ms]}ms  p50=#{result[:plain_p50_ms]}ms  p99=#{result[:plain_p99_ms]}ms"
        puts "    Fair-share:     avg=#{result[:fair_avg_ms]}ms  p50=#{result[:fair_p50_ms]}ms  p99=#{result[:fair_p99_ms]}ms"
        puts "    Overhead:       #{result[:overhead_pct]}%"

        # Dequeue should remain sub-10ms regardless of queue size
        expect(result[:fair_avg_ms]).to be < 10.0
      end
    end

    context 'with skewed distribution (90% from 1 tenant)' do
      it 'measures overhead: 10k jobs / 100 tenants (90% skew)' do
        queue = 'deq_skew_10k'
        namespace = Resque.redis.namespace

        # 9000 from partition 1, 1000 from 99 others
        9000.times do
          job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => 1 }])
          Resque.redis.redis.rpush("#{namespace}:queue:plain_#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:1", job_json)
        end
        Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, '1')

        1000.times do |i|
          pid = (i % 99) + 2
          job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => pid }])
          Resque.redis.redis.rpush("#{namespace}:queue:plain_#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{pid}", job_json)
          Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, pid.to_s)
        end

        result = measure_dequeue_overhead(queue, 10_000, 100, label: '10k jobs / 100 tenants (90% skew)', pre_populate: false)

        puts "\n  DEQUEUE | #{result[:label]}"
        puts "    Plain Resque:   avg=#{result[:plain_avg_ms]}ms  p50=#{result[:plain_p50_ms]}ms  p99=#{result[:plain_p99_ms]}ms"
        puts "    Fair-share:     avg=#{result[:fair_avg_ms]}ms  p50=#{result[:fair_p50_ms]}ms  p99=#{result[:fair_p99_ms]}ms"
        puts "    Overhead:       #{result[:overhead_pct]}%"

        expect(result[:fair_avg_ms]).to be < 10.0
      end

      it 'measures overhead: 100k jobs / 1000 tenants (99% skew)' do
        queue = 'deq_skew_100k'
        namespace = Resque.redis.namespace

        # 99000 from partition 1, 1000 from 999 others
        99_000.times do
          job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => 1 }])
          Resque.redis.redis.rpush("#{namespace}:queue:plain_#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:1", job_json)
        end
        Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, '1')

        1000.times do |i|
          pid = (i % 999) + 2
          job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => pid }])
          Resque.redis.redis.rpush("#{namespace}:queue:plain_#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{pid}", job_json)
          Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, pid.to_s)
        end

        result = measure_dequeue_overhead(queue, 100_000, 1000, label: '100k jobs / 1000 tenants (99% skew)', pre_populate: false)

        puts "\n  DEQUEUE | #{result[:label]}"
        puts "    Plain Resque:   avg=#{result[:plain_avg_ms]}ms  p50=#{result[:plain_p50_ms]}ms  p99=#{result[:plain_p99_ms]}ms"
        puts "    Fair-share:     avg=#{result[:fair_avg_ms]}ms  p50=#{result[:fair_p50_ms]}ms  p99=#{result[:fair_p99_ms]}ms"
        puts "    Overhead:       #{result[:overhead_pct]}%"

        expect(result[:fair_avg_ms]).to be < 10.0
      end
    end

    context 'with saturated partitions' do
      it 'measures overhead: 10k jobs / 100 tenants (80% saturated)' do
        queue = 'deq_sat_80'
        namespace = Resque.redis.namespace

        10_000.times do |i|
          pid = (i % 100) + 1
          job_json = Resque.encode('class' => 'BenchJob', 'args' => [{ 'account_id' => pid }])
          Resque.redis.redis.rpush("#{namespace}:queue:plain_#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:queue:#{queue}", job_json)
          Resque.redis.redis.rpush("#{namespace}:fair_share:#{queue}:sub:#{pid}", job_json)
          Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 0, pid.to_s)
        end

        # Saturate 80 of 100 partitions
        (1..80).each do |pid|
          Resque.redis.redis.set("#{namespace}:fair_share:#{queue}:#{pid}:in_flight", 50)
          Resque.redis.redis.zadd("#{namespace}:fair_share:#{queue}:partitions", 50, pid.to_s)
        end

        result = measure_dequeue_overhead(
          queue, 10_000, 100,
          label: '10k jobs / 100 tenants (80% saturated)',
          pre_populate: false
        )

        puts "\n  DEQUEUE | #{result[:label]}"
        puts "    Plain Resque:   avg=#{result[:plain_avg_ms]}ms  p50=#{result[:plain_p50_ms]}ms  p99=#{result[:plain_p99_ms]}ms"
        puts "    Fair-share:     avg=#{result[:fair_avg_ms]}ms  p50=#{result[:fair_p50_ms]}ms  p99=#{result[:fair_p99_ms]}ms"
        puts "    Overhead:       #{result[:overhead_pct]}%"

        expect(result[:fair_avg_ms]).to be < 10.0
      end
    end
  end

  # ---------- MEMORY OVERHEAD ----------

  describe 'memory (Redis) overhead' do
    [
      { jobs: 1000, partitions: 10, label: '1k jobs / 10 tenants' },
      { jobs: 1000, partitions: 100, label: '1k jobs / 100 tenants' },
      { jobs: 10_000, partitions: 100, label: '10k jobs / 100 tenants' },
      { jobs: 10_000, partitions: 1000, label: '10k jobs / 1000 tenants' }
    ].each do |scenario|
      it "measures memory: #{scenario[:label]}" do
        queue = "mem_#{scenario[:jobs]}_#{scenario[:partitions]}"

        result = measure_memory_overhead(queue, scenario[:jobs], scenario[:partitions])

        plain_kb = (result[:plain_bytes] / 1024.0).round(1)
        fair_kb = (result[:fair_bytes] / 1024.0).round(1)
        overhead_kb = (result[:overhead_bytes] / 1024.0).round(1)

        puts "\n  MEMORY | #{scenario[:label]}"
        puts "    Plain Resque:   #{plain_kb} KB"
        puts "    Fair-share:     #{fair_kb} KB"
        puts "    Overhead:       +#{overhead_kb} KB (#{result[:overhead_ratio]}x)"

        # Memory overhead should be < 3x (dual-write + metadata)
        expect(result[:overhead_ratio]).to be < 3.0
      end
    end
  end
end
