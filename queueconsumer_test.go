package queueconsumer_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/httpclienttest"
	"go.laravel.com/laraveltest"

	"github.com/jeffersongoncalves/laravel-go-queue-consumer"
)

var cfg = queueconsumer.Config{HubURL: "https://hub.test/", Token: "secret", Slug: "shop", Timeout: 5 * time.Second}

func newClient(t *testing.T) *laraveltest.Client {
	return laraveltest.New(t, laravel.Options{Packages: []laravel.Package{queueconsumer.New()}},
		laraveltest.Env(map[string]string{"QUEUE_CONSUMER_HUB_URL": "https://hub.test/", "QUEUE_CONSUMER_TOKEN": "secret",
			"QUEUE_CONSUMER_SLUG": "shop", "QUEUE_CONSUMER_PAYLOAD": "eyJqb2IiOjJ9"}))
}

type body struct {
	Slug    string `json:"slug"`
	Queue   string `json:"queue"`
	Payload string `json:"payload"`
	Delay   int    `json:"delay"`
}

func TestPushesJobsToTheHub(t *testing.T) {
	client := newClient(t)
	http := httpclienttest.New(client).Respond("hub.test/api/jobs", httpclienttest.JSON(map[string]int{"id": 7}))
	ctx := client.Context()

	driver := queueconsumer.NewDriver(cfg, nil)
	if err := driver.Push(ctx, "emails", []byte(`{"job":1}`), 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if job, err := driver.Reserve(ctx, []string{"default"}); job != nil || err != nil {
		t.Errorf("reserve = %v, %v", job, err)
	}
	sent := http.Sent()
	if len(sent) != 1 || sent[0].URL != "https://hub.test/api/jobs" || !sent[0].HasHeader("X-Laravel-Queue-Token", "secret") {
		t.Fatalf("sent = %+v", sent)
	}
	got, err := sent[0].JSON[body]()
	if err != nil || got != (body{Slug: "shop", Queue: "emails", Payload: `{"job":1}`, Delay: 30}) {
		t.Errorf("body = %+v, %v: %s", got, err, sent[0].Body)
	}
}

func TestHandsOutTheIncomingJobOnce(t *testing.T) {
	client := newClient(t)
	http := httpclienttest.New(client).Respond("*", httpclienttest.JSON(map[string]int{"id": 8}))
	ctx := client.Context()

	driver := queueconsumer.NewDriver(cfg, &queueconsumer.Incoming{Payload: []byte(`{"job":2}`), Attempts: 3})
	job, err := driver.Reserve(ctx, []string{"high"})
	if err != nil || job == nil || job.Queue() != "high" || string(job.Payload()) != `{"job":2}` || job.Attempts() != 3 {
		t.Fatalf("job = %+v, %v", job, err)
	}
	if again, _ := driver.Reserve(ctx, []string{"high"}); again != nil {
		t.Error("handed out twice")
	}
	if _, err := job.Release(ctx, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	got, _ := http.Sent()[0].JSON[body]()
	if got.Queue != "high" || got.Delay != 10 {
		t.Errorf("body = %+v", got)
	}
}

func TestErrorsWithoutAHubOrWhenRefused(t *testing.T) {
	client := newClient(t)
	httpclienttest.New(client).Respond("*", httpclienttest.Text("bad token").WithStatus(401))
	ctx := client.Context()

	noHub := cfg
	noHub.HubURL = ""
	if err := queueconsumer.NewDriver(noHub, nil).Push(ctx, "default", []byte("{}"), 0); !errors.Is(err, queueconsumer.ErrNoHub) {
		t.Errorf("err = %v", err)
	}
	err := queueconsumer.NewDriver(cfg, nil).Push(ctx, "default", []byte("{}"), 0)
	if err == nil || !strings.Contains(err.Error(), "bad token") {
		t.Errorf("err = %v", err)
	}
}
