# frozen_string_literal: true

# A real Sidekiq worker. It records the job it ran in Redis, so the Rust test
# can see that Sidekiq consumed the Rust payload.
require "json"
require "sidekiq"

class WireWorker
  include Sidekiq::Job

  def perform(arg)
    Sidekiq.redis do |conn|
      conn.call(
        "SET",
        ENV.fetch("WIRE_DONE_KEY"),
        JSON.generate("jid" => jid, "arg" => arg),
        "EX",
        120
      )
    end
  end
end

Sidekiq.configure_server do |config|
  config.redis = { url: ENV.fetch("REDIS_URL") }
end
