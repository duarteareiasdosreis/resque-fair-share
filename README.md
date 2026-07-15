# resque-fair-share

**Requires Resque >= 2.0**

Partition-level queue fairness for Resque.

A Resque plugin that implements weighted fair-share scheduling at the worker level. Instead of FIFO processing, workers rotate through partitions (accounts, tenants, teams, etc.) proportionally so that high-volume partitions don't starve smaller ones (inspired by Weighted Fair Queuing).

## Problem

A single large account enqueues thousands of jobs and occupies the queue for hours while smaller accounts wait. Standard FIFO processing means whoever enqueues first gets processed first, regardless of how many jobs they already have in flight.

## How it works

- **On enqueue**: increments a per-partition pending counter in Redis (`fair_share:{queue}:{partition_value}:pending`)
- **On dequeue (worker-side)**: instead of LPOP, a Lua script runs atomically that:
  1. Scans the first N items in the queue (configurable via `scan_size`)
  2. For each job, checks how many jobs that partition already has running
  3. Selects the job from the partition with the lowest in-flight count
  4. Removes it from the queue and returns it
- **On perform**: transitions the job from pending to in-flight, and back down on completion or failure
- **Hard cap**: configurable `max_in_flight` (default: 50 concurrent jobs per partition across all workers). Partitions at capacity are skipped entirely during dequeue.
- **Observability**: optional StatsD gauges of per-partition queue depth

The queue always drains at full speed. No jobs are artificially delayed or moved to holding queues.

## Why not resque-restriction?

`resque-restriction` pauses excess jobs into a holding queue and releases them on a timer. Fair-share instead interleaves partitions dynamically. High-volume partitions still process, just not at the expense of everyone else.

## Installation

Add to your Gemfile:

```ruby
gem 'resque-fair-share'
```

## Configuration

```ruby
Resque::FairShare.configure do |config|
  config.scan_size = 100              # how many queue items to examine per dequeue
  config.max_in_flight = 50           # hard cap per partition across all workers
  config.partition_key = :account_id  # default key to look up in job args
  config.statsd_client = MyApp.statsd # optional, must respond to #gauge
end
```

## Usage

### Basic (hash argument with a known key)

The simplest case. Your job receives a hash containing the partition identifier:

```ruby
class ProcessRecordsJob
  extend Resque::Plugins::FairShare

  @queue = :default
  fair_share_on :account_id

  def self.perform(params)
    account_id = params['account_id']
    # ...
  end
end

Resque.enqueue(ProcessRecordsJob, account_id: 42, record_ids: [1, 2, 3])
```

### Positional arguments (block form)

When the partition value isn't in a hash, use a block to extract it:

```ruby
class SyncTenantJob
  extend Resque::Plugins::FairShare

  @queue = :sync
  fair_share_on { |args| args[0] }

  def self.perform(tenant_id, options)
    # ...
  end
end

Resque.enqueue(SyncTenantJob, 'tenant_123', full: true)
```

**Note**: the block form controls how the Ruby hooks (enqueue/perform lifecycle) find the partition value. The Lua dequeue script still needs to locate the value in the job payload. If using the block form, ensure the partition value is also present as a key in a hash argument, or set `config.partition_key` to match.

### Falling back to global config

If you don't call `fair_share_on`, the plugin uses `config.partition_key` (default: `:account_id`) and searches all hash arguments for that key.

```ruby
class SimpleJob
  extend Resque::Plugins::FairShare

  @queue = :default

  def self.perform(params)
    # ...
  end
end

Resque::FairShare.configure { |c| c.partition_key = :org_id }
Resque.enqueue(SimpleJob, org_id: 7, data: 'hello')
```

## Redis keys

The plugin maintains these counters in Redis (under the `resque:` namespace):

| Key | Purpose |
|-----|---------|
| `fair_share:{queue}:{value}:pending` | Jobs enqueued but not yet picked up |
| `fair_share:{queue}:{value}:in_flight` | Jobs currently being processed |

## StatsD metrics

When `config.statsd_client` is set, the plugin emits gauges after each counter mutation:

- `resque.fair_share.{queue}.{partition_value}.pending`
- `resque.fair_share.{queue}.{partition_value}.in_flight`

Any object responding to `#gauge(name, value)` works (Datadog's `dogstatsd-ruby`, `statsd-instrument`, etc.).

## Performance

The Lua dequeue script runs atomically inside Redis. Benchmarks on a local Redis 7 instance:

| Scenario | Avg dequeue time |
|----------|-----------------|
| 100 items, 1 partition | ~0.2ms |
| 1,000 items, 10 partitions | ~0.3ms |
| 5,000 items, 100 partitions | ~0.6ms |
| 1,000 items, 95% saturated (worst case) | ~0.7ms |

Run benchmarks yourself with:

```bash
bundle exec rspec --tag benchmark
```

## Development

```bash
docker compose up -d   # starts Redis on port 6380
bundle install
bundle exec rspec      # runs unit + integration tests
bundle exec rubocop    # linting
```

Or point to an existing Redis:

```bash
REDIS_URL=redis://localhost:$PORT/15 bundle exec rspec
```

## License

MIT
