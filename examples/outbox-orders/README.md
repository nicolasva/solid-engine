# A shop with a transactional outbox

A small web application (Sinatra) takes orders in PostgreSQL. The order, its stock and the job that sends its receipt are in **one transaction**. SolidEngine reads the job in the database and gives it to an ordinary [SolidJobs](https://github.com/nicolasva/solid-jobs) worker. The outbox is [experimental](../../crates/solid-engine-outbox/README.md).

```sh
./try.sh                      # orders, while the engine, the worker and the database are killed; then the accounts
curl -d product_id=1 -d email=me@example.com http://127.0.0.1:4567/orders
curl http://127.0.0.1:4567/orders/1
docker compose down --volumes # removes everything
```

It needs Docker with Compose, and `curl`. The first build compiles the server.

| File | |
|---|---|
| [`shop.rb`](shop.rb) | the transaction, and the row of the outbox |
| [`tasks.rb`](tasks.rb) | the job. It can run several times: the key of `receipts` makes its effect unique |
| [`schema.sql`](schema.sql) | tables of the shop, tables of the outbox, rights of each account |
| [`engine.sh`](engine.sh) | first start: attaches the source to the engine |

What `try.sh` prints, for example:

```text
answers:  846 201   96 503
pens:    3 201    5 409
849 new orders, 849 orders, 849 receipts, 849 rows in the outbox, 849 executions
ok
```

- **One receipt for each order**, also for an order whose client had no answer because the database stopped just after the commit.
- **There can be more executions than orders**: a job whose worker or engine was killed at a bad moment runs again. This is why its effect has to be idempotent.
- **An order that is refused leaves no job**: there are three pens for eight clients.

It is not a model for production: the database trusts every local account, and everything is on one machine. Between two machines, the engine wants an encrypted connection (`tls_ca`).
