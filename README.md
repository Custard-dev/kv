# kv

[![CI](https://github.com/Custard-dev/kv/actions/workflows/ci.yml/badge.svg)](https://github.com/Custard-dev/kv/actions/workflows/ci.yml)

In-memory key-value HTTP API server written with the Go standard library. Supports per-key TTL, JSON access logs and graceful shutdown.

## Run

```sh
go run .
```

Prebuilt binaries are on [Releases](https://github.com/Custard-dev/kv/releases).

Or with Docker:

```sh
docker build -t kv .
docker run --rm -p 8080:8080 kv
```

Options:

| Flag | Default | Description |
| --- | --- | --- |
| `-addr` | `:8080` | Listen address |
| `-data-file` | `""` | Path to JSON snapshot file loaded on startup and saved on shutdown |
| `-max-keys` | `10000` | Maximum number of keys (`0` for unlimited) |
| `-max-body` | `65536` | Maximum request body size in bytes |
| `-gc-interval` | `1m` | Expired key cleanup interval (`0` to disable) |
| `-shutdown-timeout` | `5s` | Graceful shutdown timeout |
| `-version` | `false` | Print version and exit |

## API

### Health check

```sh
curl http://localhost:8080/healthz
```

### Metrics

```sh
curl http://localhost:8080/metrics
```

Exports `kv_requests_total`, `kv_errors_total` and `kv_keys` in Prometheus text format.

### Set a key

```sh
curl -X PUT http://localhost:8080/v1/keys/greeting \
  -H 'Content-Type: application/json' \
  -d '{"value":"hello","ttl":"60s"}'
```

Returns `201 Created` for a new key and `200 OK` when updating an existing key. `ttl` is optional and accepts Go duration strings (`30s`, `5m`, `1h`).

### List keys

```sh
curl 'http://localhost:8080/v1/keys?prefix=user:'
```

Returns sorted, non-expired keys as JSON (`{"keys":["user:1","user:2"]}`). `prefix` is optional.

### Get a key

```sh
curl http://localhost:8080/v1/keys/greeting
```

### Delete a key

```sh
curl -X DELETE http://localhost:8080/v1/keys/greeting
```

Returns `204 No Content` when deleted or `404 Not Found` if the key does not exist.

## License

MIT
