# frozen_string_literal: true

require "solid_jobs"
require_relative "shop"

SolidJobs.configure do |config|
  config.backend = :engine
  config.backends = {engine: {adapter: :solid_engine, url: ENV.fetch("SOLID_ENGINE_URL"), channel_ids: {Shop::CHANNEL => 5}, lease_ms: 5_000}}
  config.channels = [Shop::CHANNEL]
  config.execution_mode = :thread
end

# Sends the receipt of an order. It can run several times: what it does must then change nothing.
class SendReceipt
  include SolidJobs::Task

  task_options channel: Shop::CHANNEL

  def execute_task(order_id)
    database = Shop.connect
    database.exec_params("INSERT INTO app.executions (order_id) VALUES ($1)", [order_id])
    database.exec_params(<<~SQL, [order_id])
      INSERT INTO app.receipts (order_id, text)
      SELECT o.id, format('Thank you for your %s x %s', o.quantity, p.name) FROM app.orders o JOIN app.products p ON p.id = o.product_id WHERE o.id = $1
      ON CONFLICT DO NOTHING
    SQL
  ensure
    database&.close
  end
end
