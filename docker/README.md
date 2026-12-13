# Local infrastructure

| Service | Image | Host port | Role |
|---|---|---|---|
| `redis` | `redis:7.4.2` | `6382` | Region **us** (the default region) |
| `redis-eu` | `redis:7.4.2` | `6383` | Region **eu** |
| `redis-asia` | `redis:7.4.2` | `6384` | Region **asia** |
| `redis-global` | `redis:7.4.2` | `6385` | Global quota coordinator (direct, for inspection and tests) |
| `toxiproxy` | `ghcr.io/shopify/toxiproxy:2.12.0` | `6386`, API `8474` | The app's way to the coordinator: adds latency or cuts it off |
| `postgres` | `postgres:17-alpine` | `127.0.0.1:5434` | Subscription plans and the outbox (database/user `rate_limiter`, no password: local only) |
| `kafka` | `apache/kafka:3.9.1` | `9095` | Plan-change events to every gateway |

The app defaults match region us (`REDIS_PORT=6382`, `REGION=us`, `COORDINATOR_PORT=6386`).

## Run

Needs Docker Desktop. From the project root:

```bash
docker compose -f docker/docker-compose.yml up -d
```

```bash
docker exec rate-limiter-redis redis-cli ping
```

## Stop

```bash
docker compose -f docker/docker-compose.yml down
```

## Simulate a Redis outage

`pause` freezes Redis without closing connections, so calls time out (the hardest case). `stop` refuses them.

```bash
docker pause rate-limiter-redis
```

```bash
docker unpause rate-limiter-redis
```

## Multi-region (global quota)

One instance per region, each with its own Redis; all share the coordinator:

```bash
java -jar build/libs/rate-limiter-0.0.1-SNAPSHOT.jar --server.port=8082 --rate-limiter.region=us --spring.data.redis.port=6382
```

```bash
java -jar build/libs/rate-limiter-0.0.1-SNAPSHOT.jar --server.port=8083 --rate-limiter.region=eu --spring.data.redis.port=6383
```

```bash
java -jar build/libs/rate-limiter-0.0.1-SNAPSHOT.jar --server.port=8084 --rate-limiter.region=asia --spring.data.redis.port=6384
```

Add an 80 ms cross-region round trip to the coordinator (Toxiproxy forgets it on restart):

```bash
curl -X POST localhost:8474/proxies/coordinator/toxics -d '{"name":"cross-region","type":"latency","stream":"downstream","attributes":{"latency":80}}'
```

```bash
curl -X DELETE localhost:8474/proxies/coordinator/toxics/cross-region
```

Cut the coordinator off, and bring it back:

```bash
curl -X POST localhost:8474/proxies/coordinator -d '{"enabled":false}'
```

```bash
curl -X POST localhost:8474/proxies/coordinator -d '{"enabled":true}'
```

## Useful commands

```bash
docker exec rate-limiter-redis redis-cli --scan --pattern 'rate_limit:*'
```

```bash
docker exec rate-limiter-redis redis-cli ZRANGE rate_limit:user:1:login:sliding_log 0 -1 WITHSCORES
```

```bash
docker exec rate-limiter-redis-global redis-cli --scan --pattern 'rate_limit:*:global'
```

## Subscription plans

```bash
curl -X PUT localhost:8082/admin/users/42/plan -H 'Content-Type: application/json' -d '{"plan":"PRO"}'
```

```bash
curl localhost:8083/admin/users/42/plan
```

```bash
docker exec rate-limiter-postgres psql -U rate_limiter -c 'SELECT * FROM user_plan ORDER BY updated_at DESC LIMIT 5'
```

```bash
docker exec rate-limiter-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9095 --topic plan-changed --from-beginning
```
