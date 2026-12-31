# frozen_string_literal: true

require "json"
require "pg"
require "securerandom"

# The shop: an order, its stock and its job are in one transaction.
module Shop
  CHANNEL = "receipts"
  OutOfStock = Class.new(StandardError)

  def self.connect = PG.connect(ENV.fetch("DATABASE_URL"))

  # Returns the identity of the order. With an error, nothing remains: neither the order, nor its job.
  def self.order(database, product_id:, quantity:, email:)
    database.transaction do
      updated = database.exec_params(
        "UPDATE app.products SET stock = stock - $2 WHERE id = $1 AND stock >= $2", [product_id, quantity]
      )
      raise OutOfStock if updated.cmd_tuples.zero?

      id = database.exec_params(
        "INSERT INTO app.orders (product_id, quantity, email) VALUES ($1, $2, $3) RETURNING id", [product_id, quantity, email]
      ).getvalue(0, 0).to_i
      enqueue(database, "SendReceipt", id)
      id
    end
  end

  # What SolidJobs would send to the engine, written in the outbox: the worker sees no difference.
  def self.enqueue(database, task, *arguments)
    id, now = SecureRandom.uuid, (Time.now.to_f * 1000).to_i
    envelope = {id: id, task: task, arguments: arguments, channel: CHANNEL, max_failures: 10, created_ms: now, queued_ms: now}
    database.exec_params(
      "INSERT INTO app.solid_engine_outbox (id, channel, payload, max_attempts) VALUES ($1, $2, convert_to($3, 'UTF8'), 11)",
      [id, CHANNEL, JSON.generate(envelope)]
    )
  end
end
