module Resque
  module FairShare
    # Overrides Resque::Job.reserve to use fair-share dequeuing instead of LPOP.
    # Prepended onto Resque::Job's singleton class on require.
    module Reserve
      def reserve(queue)
        if fair_share_active?(queue)
          payload = Resque::FairShare::Dequeue.perform(queue)
          return new(queue, payload) if payload

          nil
        else
          super
        end
      end

      private

      def fair_share_active?(queue)
        namespace = Resque.redis.namespace
        partitions_key = "#{namespace}:fair_share:#{queue}:partitions"
        Resque.redis.redis.exists?(partitions_key)
      end
    end
  end
end

Resque::Job.singleton_class.prepend(Resque::FairShare::Reserve)
