# resque-fair-share

Account-level queue fairness for Resque.

A Resque plugin that implements weighted fair-share scheduling at the worker level. Instead of FIFO processing, workers rotate through accounts proportionally so that high-volume accounts don't starve smaller ones.

## Problem

A single large account enqueues thousands of jobs and occupies the queue for hours while smaller accounts wait. Standard FIFO processing means whoever enqueues first gets processed first, regardless of how many jobs they already have in flight.

## How it works

- **On enqueue**: increments a per-account pending counter in Redis (`fair_share:{queue}:{account_id}`)
- **On dequeue (worker-side)**: instead of LPOP, uses a Lua script that:
  1. Scans the first N items in the queue
  2. Selects the job belonging to the account with the highest pending/running ratio
  3. Pops that job atomically
- **Hard cap**: configurable `max_in_flight_per_account` (default: 50 concurrent jobs per account across all workers)
- **Observability**: emits statsd gauges of per-account queue depth

## Why not resque-restriction?

`resque-restriction` pauses excess jobs into a holding queue and releases them on a timer. Fair-share instead interleaves accounts dynamically — high-volume accounts still process, just not at the expense of everyone else. No jobs get delayed artificially; the queue drains at full speed but fairly.

## Installation

Add to your Gemfile:

```ruby
gem "resque-fair-share"
```

## Configuration

```ruby
Resque::FairShare.configure do |config|
  config.scan_size = 100                    # how many queue items to scan per dequeue
  config.max_in_flight_per_account = 50     # hard cap per account across all workers
  config.account_key = :account_id          # job argument key used to identify accounts
  config.statsd_client = MyApp.statsd       # optional, for per-account depth gauges
end
```

## Usage

Include the plugin in your job class:

```ruby
class ProcessRecordsJob
  extend Resque::FairShare::Job

  @queue = :default

  def self.perform(account_id:, record_ids:)
    # ...
  end
end
```

## Development

```bash
bundle install
bundle exec rake spec
```

## License

MIT
