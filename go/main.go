package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

type config struct {
	Operation, Topic, Subscription, Compression string
	Messages, Warmup, Size, Concurrency         int
	Batching                                    bool
	ReceiverQueue                               int `json:"receiver_queue"`
	BatchSize                                   int `json:"batch_size"`
	BatchDelayMS                                int `json:"batch_delay_ms"`
	LatencyEvery                                int `json:"latency_every"`
}

type result struct {
	Version    string        `json:"version"`
	DurationUS int64         `json:"duration_us"`
	CPUUS      int           `json:"cpu_us"`
	MemoryPeak int           `json:"memory_peak"`
	PerSecond  map[int64]int `json:"per_second"`
	LatencyUS  []int64       `json:"latency_us"`
}

type measurement struct {
	started   time.Time
	cpu       int
	perSecond map[int64]int
	latency   []int64
}

func start() measurement {
	return measurement{cpu: cpuUS(), started: time.Now(), perSecond: map[int64]int{}}
}

func (m measurement) count(messages int) {
	m.perSecond[int64(time.Since(m.started)/time.Second)] += messages
}

func (m measurement) finish() result {
	return result{version(), time.Since(m.started).Microseconds(), cpuUS() - m.cpu,
		number(cgroup("memory.peak")), m.perSecond, m.latency}
}

func version() string {
	info, _ := debug.ReadBuildInfo()
	for _, dep := range info.Deps {
		if dep.Path == "github.com/apache/pulsar-client-go" {
			return strings.TrimPrefix(dep.Version, "v")
		}
	}
	panic("pulsar-client-go is not in the build info")
}

func cpuUS() int { return number(strings.Fields(cgroup("cpu.stat"))[1]) }

func cgroup(file string) string { return string(must(os.ReadFile("/sys/fs/cgroup/" + file))) }

func number(s string) int { return must(strconv.Atoi(strings.TrimSpace(s))) }

func must[T any](value T, err error) T {
	check(err)
	return value
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func main() {
	var c config
	check(json.Unmarshal([]byte(os.Args[1]), &c))
	client := must(pulsar.NewClient(pulsar.ClientOptions{URL: "pulsar://pulsar:6650"}))
	defer client.Close()
	run := produce
	if c.Operation == "consumer" {
		run = consume
	}
	check(json.NewEncoder(os.Stdout).Encode(run(client, c)))
}

func consume(client pulsar.Client, c config) result {
	consumer := must(client.Subscribe(pulsar.ConsumerOptions{
		Topic: c.Topic, SubscriptionName: c.Subscription, Type: pulsar.Shared,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest, ReceiverQueueSize: c.ReceiverQueue,
	}))
	defer consumer.Close()
	receive := func() {
		message := must(consumer.Receive(context.Background()))
		if len(message.Payload()) != c.Size {
			check(fmt.Errorf("unexpected payload size"))
		}
		check(consumer.Ack(message))
	}
	for i := 0; i < c.Warmup; i++ {
		receive()
	}
	m := start()
	for i := 1; i <= c.Messages; i++ {
		receive()
		if i%100 == 0 {
			m.count(100)
		}
	}
	return m.finish()
}

func produce(client pulsar.Client, c config) result {
	compression := map[string]pulsar.CompressionType{"none": pulsar.NoCompression, "zstd": pulsar.ZSTD}
	producer := must(client.CreateProducer(pulsar.ProducerOptions{
		Topic: c.Topic, MaxPendingMessages: c.Concurrency, CompressionType: compression[c.Compression],
		DisableBatching: !c.Batching, BatchingMaxMessages: uint(c.BatchSize),
		BatchingMaxPublishDelay: time.Duration(c.BatchDelayMS) * time.Millisecond,
	}))
	defer producer.Close()
	sendAll(producer, c.Warmup, c)
	return sendAll(producer, c.Messages, c).finish()
}

// Each of the concurrent senders waits for its message to be acknowledged before sending the next.
func sendAll(producer pulsar.Producer, messages int, c config) measurement {
	payload := make([]byte, c.Size)
	m := start()
	done := make(chan []int64)
	for sender := 0; sender < c.Concurrency; sender++ {
		go func() {
			var latency []int64
			ack := make(chan error, 1)
			for i := 0; i < messages/c.Concurrency; i++ {
				sampled := (sender+i)%c.LatencyEvery == 0
				var before time.Time
				if sampled {
					before = time.Now()
				}
				// Send flushes the batch it adds to, which would defeat batching.
				producer.SendAsync(context.Background(), &pulsar.ProducerMessage{Payload: payload},
					func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) { ack <- err })
				check(<-ack)
				if sampled {
					latency = append(latency, time.Since(before).Microseconds())
				}
			}
			done <- latency
		}()
	}
	for sender := 0; sender < c.Concurrency; sender++ {
		m.latency = append(m.latency, <-done...)
	}
	return m
}
