# frozen_string_literal: true

# Push one job the way a Sidekiq client does, then print its jid.
require "json"
require "sidekiq"

Sidekiq.configure_client do |config|
  config.redis = { url: ENV.fetch("REDIS_URL") }
end

jid = Sidekiq::Client.push(
  "class" => "WireWorker",
  "args" => [JSON.parse(ENV.fetch("WIRE_ARGS"))],
  "queue" => ENV.fetch("WIRE_QUEUE")
)

puts JSON.generate("jid" => jid)
