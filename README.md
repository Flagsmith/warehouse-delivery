# Warehouse delivery

Reads experiment events from the `external_warehouse_events` Kafka topic and inserts each customer's events into their own data warehouse. If a customer's warehouse rejects their events, the connection shows as errored in the dashboard and the events are written to the `external_warehouse_events_retry` topic. A second loop in the same process reads that topic and tries each event again once `RETRY_DELAY_MS` has passed since it failed, up to `MAX_RETRIES` times, after which it is dropped and logged. Connection targets come from the `experimentation_delivery_connections` db view in Flagsmith's Postgres, and each connection's delivery status is written to the `experimentation_warehousedeliverystatus` table there.

## Local development

Requires [uv](https://github.com/astral-sh/uv) and Python 3.14.

```
make install            # first time: make lock, then make install
make lint
make typecheck
make test
make run
```

`make test` needs a Postgres at `DATABASE_URL`; each database test works in its own throwaway schema.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | required | Broker list, as for the ingestion server |
| `KAFKA_AUTH` | `scram` | `scram` for MSK with SASL/SCRAM over TLS, `none` for local brokers |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | required with `scram` | SCRAM credentials |
| `DATABASE_URL` | required | Flagsmith's Postgres, for connections and delivery status |
| `WAREHOUSE_CREDENTIALS_SECRET` | required | Same value as the API; derives the key that decrypts connection credentials |
| `EXTERNAL_WAREHOUSE_TOPIC` | `external_warehouse_events` | Topic to deliver from |
| `EXTERNAL_WAREHOUSE_RETRY_TOPIC` | `external_warehouse_events_retry` | Topic failed deliveries are written to |
| `KAFKA_CONSUMER_GROUP` | `warehouse-delivery` | Consumer group |
| `KAFKA_RETRY_CONSUMER_GROUP` | `warehouse-delivery-retry` | Consumer group for the retry topic |
| `RETRY_DELAY_MS` | `300000` | How long after a failure an event is tried again; at most 300000 |
| `MAX_RETRIES` | `12` | Retries per event before it is dropped |
| `BATCH_MAX_RECORDS` | `5000` | Records per consumed batch |
| `BATCH_MAX_WAIT_MS` | `5000` | Longest wait for a batch to fill |
| `DELIVERY_CONCURRENCY` | `16` | Customers inserted at the same time within a batch |
| `DATABASE_POOL_SIZE` | `4` | Connections to Flagsmith's Postgres, shared by both loops |
| `SENTRY_DSN` | unset | Where error logs and crashes are reported; unset turns Sentry off |
| `SENTRY_ENVIRONMENT` | `production` | Environment the Sentry events are tagged with |

## PostgreSQL warehouses

Each insert into a customer's PostgreSQL opens its own connection, with the stored `sslmode` (`require`, or `disable` on self-hosted), and writes the batch with one `COPY` into `<schema>.events`. The customer's user needs `USAGE` on the schema and `SELECT, INSERT` on the table.

## Snowflake warehouses

Each insert appends the batch to `<DATABASE>.<SCHEMA>.EVENTS` through the Snowpipe Streaming REST API, with no warehouse running. The service signs a key-pair JWT for the stored user with their private key, looks up the account's ingest host, and exchanges the JWT for a token scoped to that host; both are cached, the token until shortly before its hour is up. A table that no longer matches the setup SQL is not reported on the dashboard, because Snowflake accepts the batch and rejects the rows afterwards. The user's default role needs `USAGE` on the database and schema and `INSERT` on the table. The setup SQL also grants `SELECT`, which the Flagsmith API needs to read results.

## Kafka topics

The service does not create topics. Before starting it, create the retry topic (`EXTERNAL_WAREHOUSE_RETRY_TOPIC`) with the same partition count as the events topic, and give the Kafka user read and write access to it and access to the `KAFKA_RETRY_CONSUMER_GROUP` consumer group. If the topic is missing, the first failed delivery stops the service without committing the batch.

## Running the image

```
docker build -t warehouse-delivery .
docker run --rm \
  -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092 -e KAFKA_AUTH=none \
  -e DATABASE_URL=postgresql://postgres:password@host.docker.internal:5432/flagsmith \
  -e WAREHOUSE_CREDENTIALS_SECRET=dev \
  warehouse-delivery
```

## Deployment

Runs as the `warehouse-delivery` ECS service in the `flagsmith-experimentation` cluster, in staging and production. One Fargate task, no load balancer: it only connects out, to Kafka, Flagsmith's Postgres, and customers' warehouses.

- **Deploys**: a push to `main` deploys staging; a `v*` tag deploys production.
- **Infrastructure**: the ECR repository, log group, security group, execution role, Kafka user and credentials secret all come from `flagsmith/pulumi`. Change them there, not by hand. Only the ECS service itself is created by hand.
- **Secrets**: `WAREHOUSE_CREDENTIALS_SECRET` is shared with the Flagsmith API, which encrypts connection credentials with it. Both must read the same secret, or nothing here can decrypt them.
- **Logs**: `/ecs/warehouse-delivery` in CloudWatch.
- **Rollback**: deploy the previous image. The task keeps no state, and Kafka picks up from the last committed offset.
