package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

type config struct {
	Operation, Topic, Subscription, Compression string
	Messages, Warmup, Size, Concurrency         int
	Workers, Connections                        int
	Batching                                    bool
	ReceiverQueue                               int  `json:"receiver_queue"`
	AckGroupSize                                int  `json:"ack_group_size"`
	AckDelayMS                                  int  `json:"ack_delay_ms"`
	BatchIndexAck                               bool `json:"batch_index_ack"`
	BatchSize                                   int  `json:"batch_size"`
	BatchDelayMS                                int  `json:"batch_delay_ms"`
	LatencyEvery                                int  `json:"latency_every"`
	Properties                                  map[string]string
}

type result struct {
	Version    string  `json:"version"`
	DurationUS int64   `json:"duration_us"`
	CPUUS      int     `json:"cpu_us"`
	MemoryPeak int     `json:"memory_peak"`
	LatencyUS  []int64 `json:"latency_us"`
}

type measurement struct {
	started time.Time
	cpu     int
	latency []int64
}

func start() measurement { return measurement{cpu: cpuUS(), started: time.Now()} }

func (m measurement) finish() result {
	return result{version(), time.Since(m.started).Microseconds(), cpuUS() - m.cpu,
		number(cgroup("memory.peak")), m.latency}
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
	// A client opens one connection to the broker.
	clients := make([]pulsar.Client, c.Connections)
	for i := range clients {
		clients[i] = must(pulsar.NewClient(pulsar.ClientOptions{URL: "pulsar://pulsar:6650"}))
	}
	run := produce
	if c.Operation == "consumer" {
		run = consume
	}
	check(json.NewEncoder(os.Stdout).Encode(run(clients, c)))
}

func consume(clients []pulsar.Client, c config) result {
	consumers := make([]pulsar.Consumer, c.Workers)
	for i := range consumers {
		consumers[i] = must(clients[i%len(clients)].Subscribe(pulsar.ConsumerOptions{
			Topic: c.Topic, SubscriptionName: c.Subscription, Type: pulsar.Shared,
			ReceiverQueueSize: c.ReceiverQueue, EnableBatchIndexAcknowledgment: c.BatchIndexAck,
			AckGroupingOptions: &pulsar.AckGroupingOptions{
				MaxSize: uint32(c.AckGroupSize), MaxTime: time.Duration(c.AckDelayMS) * time.Millisecond,
			},
		}))
	}
	var handled atomic.Int64
	warm, done := make(chan struct{}), make(chan struct{})
	for _, consumer := range consumers {
		go func() {
			for {
				message := must(consumer.Receive(context.Background()))
				if len(message.Payload()) != c.Size || len(message.Properties()) != len(c.Properties) {
					check(fmt.Errorf("unexpected message"))
				}
				check(consumer.Ack(message))
				switch handled.Add(1) {
				case int64(c.Warmup):
					close(warm)
				case int64(c.Warmup + c.Messages):
					close(done)
				}
			}
		}()
	}
	<-warm
	m := start()
	<-done
	return m.finish()
}

func produce(clients []pulsar.Client, c config) result {
	compression := map[string]pulsar.CompressionType{"none": pulsar.NoCompression, "zstd": pulsar.ZSTD}
	producers := make([]pulsar.Producer, c.Workers)
	for i := range producers {
		producers[i] = must(clients[i%len(clients)].CreateProducer(pulsar.ProducerOptions{
			Topic: c.Topic, MaxPendingMessages: c.Concurrency, CompressionType: compression[c.Compression],
			DisableBatching: !c.Batching, BatchingMaxMessages: uint(c.BatchSize),
			BatchingMaxPublishDelay: time.Duration(c.BatchDelayMS) * time.Millisecond,
		}))
	}
	payloads := must(io.ReadAll(os.Stdin))
	sendAll(producers, payloads, c.Warmup, c)
	return sendAll(producers, payloads, c.Messages, c).finish()
}

// Each of the concurrent senders waits for its message to be acknowledged before sending the next.
func sendAll(producers []pulsar.Producer, payloads []byte, messages int, c config) measurement {
	m := start()
	done := make(chan []int64)
	for sender := 0; sender < c.Concurrency; sender++ {
		go func() {
			producer := producers[sender%len(producers)]
			offset := sender * c.Size % len(payloads)
			payload := payloads[offset : offset+c.Size]
			key := fmt.Sprintf("customer-%d", sender+1)
			var latency []int64
			ack := make(chan error, 1)
			for i := 0; i < messages/c.Concurrency; i++ {
				sampled := (sender+i)%c.LatencyEvery == 0
				var before time.Time
				if sampled {
					before = time.Now()
				}
				// Send flushes the batch it adds to, which would defeat batching.
				message := &pulsar.ProducerMessage{Payload: payload, Key: key, Properties: c.Properties}
				producer.SendAsync(context.Background(), message,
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
