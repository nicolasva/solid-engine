# frozen_string_literal: true

require "sinatra"
require_relative "shop"

set :host_authorization, {permitted_hosts: []}

# One connection for each thread, and a new one after an interruption of the database.
def database
  known = Thread.current[:database]
  return known if known && known.status == PG::CONNECTION_OK

  Thread.current[:database] = Shop.connect
end

post "/orders" do
  content_type :json
  id = Shop.order(database, product_id: params.fetch("product_id"), quantity: params.fetch("quantity", 1), email: params.fetch("email"))
  status 201
  JSON.generate(id: id)
rescue Shop::OutOfStock
  halt 409, JSON.generate(error: "out of stock")
rescue PG::Error
  # The order may be committed: only a look at the database can tell.
  halt 503, JSON.generate(error: "database unavailable")
end

get "/orders/:id" do
  content_type :json
  found = database.exec_params(
    "SELECT o.id, o.email, r.text AS receipt FROM app.orders o LEFT JOIN app.receipts r ON r.order_id = o.id WHERE o.id = $1", [params["id"]]
  )
  halt 404 if found.ntuples.zero?
  JSON.generate(found[0])
end
