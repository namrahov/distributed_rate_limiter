# Local infrastructure

| Service | Image | Host port |
|---|---|---|
| Redis | `redis:7.4.2` | `6382` |

The app default matches this port (`REDIS_PORT=6382`).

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

## Useful commands

```bash
docker exec rate-limiter-redis redis-cli --scan --pattern 'rate_limit:*'
```

```bash
docker exec rate-limiter-redis redis-cli ZRANGE rate_limit:user:1:login:sliding_log 0 -1 WITHSCORES
```
