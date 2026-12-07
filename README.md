![Laravel Go Queue Consumer](banners/laravel-go-queue-consumer.png)

# Laravel Go Queue Consumer

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-go-queue-consumer?style=flat-square)](https://github.com/jeffersongoncalves/laravel-go-queue-consumer/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-go-queue-consumer/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-go-queue-consumer/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-go-queue-consumer?style=flat-square)](LICENSE.md)

A `hub` queue connection for [Laravel for Go](https://go.laravel.com): dispatching to it POSTs the job to a queue hub (`<hub>/api/jobs`, with the `X-Laravel-Queue-Token` header) instead of storing it. The hub runs the job when it's due by starting the app as `your-app queue:work hub --max-jobs=1` with the job in `QUEUE_CONSUMER_PAYLOAD` (base64), `QUEUE_CONSUMER_QUEUE` and `QUEUE_CONSUMER_ATTEMPTS`: the driver hands that one job to the worker. A released job goes back to the hub with its delay; a job that fails for good lands in the app's failed jobs, as with any driver.

Go port of [jeffersongoncalves/laravel-queue-consumer](https://github.com/jeffersongoncalves/laravel-queue-consumer).

> Laravel for Go is in beta (0.x). This module follows it and may break with it until 1.0.

## Installation

```bash
go get github.com/jeffersongoncalves/laravel-go-queue-consumer
```

```go
import queueconsumer "github.com/jeffersongoncalves/laravel-go-queue-consumer"

laravel.Options{
	Packages: []laravel.Package{queueconsumer.New()},
}
```

| Env | Default | |
|---|---|---|
| `QUEUE_CONSUMER_HUB_URL` | | The hub's base URL |
| `QUEUE_CONSUMER_TOKEN` | | Sent as `X-Laravel-Queue-Token` |
| `QUEUE_CONSUMER_SLUG` | working directory name | Which app the hub runs |
| `QUEUE_CONSUMER_TIMEOUT` | `5` | Seconds |

Set `QUEUE_CONNECTION=hub` (or dispatch on the `hub` connection) to send jobs to the hub. An app connection named `hub` in `laravel.Options.QueueConnections` replaces the package's.

## Usage

Dispatch jobs as usual. Every push sends `{"slug", "path", "queue", "delay", "payload"}` to the hub; connection errors are retried 3 times, a refusal is an error with the hub's answer. `queueconsumer.NewDriver(cfg, incoming)` builds the driver without the framework.

## Testing

```bash
go test ./...
```

## License

The MIT License (MIT). See [LICENSE](LICENSE.md).
