// Package queueconsumer is a "hub" queue connection for Laravel for Go.
//
// Dispatching to the hub connection POSTs the job to a queue hub (<hub>/api/jobs, with the
// X-Laravel-Queue-Token header) instead of storing it. The hub runs the job when it's due by
// starting the app as `<app> queue:work hub --max-jobs=1` with the job in
// QUEUE_CONSUMER_PAYLOAD (base64), QUEUE_CONSUMER_QUEUE and QUEUE_CONSUMER_ATTEMPTS: the driver
// hands that one job to the worker. A released job goes back to the hub with its delay; a job
// that fails for good lands in the app's failed jobs, as with any driver.
package queueconsumer

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/httpclient"
	"go.laravel.com/queue"
)

// Config is the package config, read from QUEUE_CONSUMER_* env vars.
type Config struct {
	// HubURL (QUEUE_CONSUMER_HUB_URL) is the hub's base URL.
	HubURL string
	// Token (QUEUE_CONSUMER_TOKEN) is sent as X-Laravel-Queue-Token.
	Token string
	// Slug (QUEUE_CONSUMER_SLUG), default the working directory's name: which app the hub runs.
	Slug string
	// Timeout (QUEUE_CONSUMER_TIMEOUT, seconds), default 5.
	Timeout time.Duration
}

func workingDir() string {
	dir, _ := os.Getwd()
	return dir
}

// DefaultConfig is the config without env vars.
func DefaultConfig() Config {
	return Config{Slug: filepath.Base(workingDir()), Timeout: 5 * time.Second}
}

// Incoming is the job the hub handed to this process.
type Incoming struct {
	Queue    string
	Payload  []byte
	Attempts int
}

// Package registers the hub connection.
type Package struct {
	configure []func(cfg *Config)
}

// New returns the package. configure runs after the env vars.
func New(configure ...func(cfg *Config)) *Package { return &Package{configure: configure} }

// Register reads QUEUE_CONSUMER_* and adds the "hub" queue connection (an app connection with
// the same name replaces it).
func (p *Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := DefaultConfig()
	cfg.HubURL = env.String("QUEUE_CONSUMER_HUB_URL", "")
	cfg.Token = env.String("QUEUE_CONSUMER_TOKEN", "")
	cfg.Slug = env.String("QUEUE_CONSUMER_SLUG", cfg.Slug)
	cfg.Timeout = time.Duration(env.Int("QUEUE_CONSUMER_TIMEOUT", 5)) * time.Second
	for _, c := range p.configure {
		c(&cfg)
	}
	var incoming *Incoming
	if payload, err := base64.StdEncoding.DecodeString(env.String("QUEUE_CONSUMER_PAYLOAD", "")); err == nil && len(payload) > 0 {
		incoming = &Incoming{Queue: env.String("QUEUE_CONSUMER_QUEUE", ""), Payload: payload,
			Attempts: max(env.Int("QUEUE_CONSUMER_ATTEMPTS", 1), 1)}
	}
	app.QueueConnection("hub", queue.Connection{Driver: NewDriver(cfg, incoming), Queue: "default"})
	return nil
}

// Driver is the hub queue driver.
type Driver struct {
	config   Config
	mu       sync.Mutex
	incoming *Incoming
}

// NewDriver returns a driver that hands out incoming (nil = none) once.
func NewDriver(cfg Config, incoming *Incoming) *Driver {
	return &Driver{config: cfg, incoming: incoming}
}

// ErrNoHub is returned when pushing without QUEUE_CONSUMER_HUB_URL.
var ErrNoHub = errors.New("queueconsumer: QUEUE_CONSUMER_HUB_URL is not set")

func (d *Driver) send(ctx context.Context, queueName string, payload []byte, delay time.Duration) error {
	if d.config.HubURL == "" {
		return ErrNoHub
	}
	client := httpclient.BaseURL(strings.TrimRight(d.config.HubURL, "/")).
		Header("X-Laravel-Queue-Token", d.config.Token).Timeout(d.config.Timeout).AcceptJSON().
		JSON(map[string]any{"slug": d.config.Slug, "path": workingDir(), "queue": queueName,
			"delay": int(delay.Seconds()), "payload": string(payload)})
	var res *httpclient.Response
	var err error
	// Connection errors are retried (3 attempts); a refusal is not.
	for attempt := range 3 {
		if res, err = client.Post(ctx, "/api/jobs"); err == nil {
			break
		}
		if attempt < 2 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if err != nil {
		return err
	}
	if res.Failed() {
		return fmt.Errorf("queueconsumer: the queue hub refused the job (%d): %s", res.Status, res.Body)
	}
	return nil
}

// Push sends the job to the hub.
func (d *Driver) Push(ctx context.Context, queueName string, payload []byte, delay time.Duration) error {
	return d.send(ctx, queueName, payload, delay)
}

// Reserve hands out the incoming job once.
func (d *Driver) Reserve(_ context.Context, queues []string) (queue.Reserved, error) {
	d.mu.Lock()
	job := d.incoming
	d.incoming = nil
	d.mu.Unlock()
	if job == nil {
		return nil, nil
	}
	name := job.Queue
	if name == "" && len(queues) > 0 {
		name = queues[0]
	}
	if name == "" {
		name = "default"
	}
	return &Job{driver: d, queue: name, payload: job.Payload, attempts: job.Attempts}, nil
}

// Clear deletes nothing: the hub owns the jobs.
func (d *Driver) Clear(context.Context, string) (int64, error) { return 0, nil }

// Job is the job the hub handed in.
type Job struct {
	driver   *Driver
	queue    string
	payload  []byte
	attempts int
}

func (j *Job) Queue() string                        { return j.queue }
func (j *Job) Payload() []byte                      { return j.payload }
func (j *Job) Attempts() int                        { return j.attempts }
func (j *Job) Renew(context.Context) (bool, error)  { return true, nil }
func (j *Job) Delete(context.Context) (bool, error) { return true, nil }

// Release hands the job back to the hub with its delay.
func (j *Job) Release(ctx context.Context, delay time.Duration) (bool, error) {
	return true, j.driver.send(ctx, j.queue, j.payload, delay)
}
