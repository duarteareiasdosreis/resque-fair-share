module Resque
  module FairShare
    # Overrides Resque::Job.reserve to use fair-share dequeuing instead of LPOP.
    # Prepended onto Resque::Job's singleton class on require.
    module Reserve
      def reserve(queue)
        payload = Resque::FairShare::Dequeue.perform(queue)
        return nil unless payload

        new(queue, payload)
      end
    end
  end
end

Resque::Job.singleton_class.prepend(Resque::FairShare::Reserve)
