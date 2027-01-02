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
	Messages, Warmup, Size, Senders             int
	Workers, Connections                        int
	Batching                                    bool
	ReceiverQueue                               int  `json:"receiver_queue"`
	AckGroupSize                                int  `json:"ack_group_size"`
	AckDelayMS                                  int  `json:"ack_delay_ms"`
	BatchIndexAck                               bool `json:"batch_index_ack"`
	BatchSize                                   int  `json:"batch_size"`
	BatchDelayMS                                int  `json:"batch_delay_ms"`
	InFlight                                    int  `json:"in_flight"`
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
	// Workers have a client each if there are enough connections. A client opens one connection to the broker.
	options := pulsar.ClientOptions{URL: "pulsar://pulsar:6650"}
	if c.Connections > c.Workers {
		// Partitions take turns with lookups, so two of them could share a connection if there were only two.
		options.MaxConnectionsPerBroker = 100
	}
	clients := make([]pulsar.Client, min(c.Workers, c.Connections))
	for i := range clients {
		clients[i] = must(pulsar.NewClient(options))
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
	result := m.finish()
	// Send the last acknowledgements, or Pulsar may redeliver their messages while the consumers disconnect.
	time.Sleep(2 * time.Duration(c.AckDelayMS) * time.Millisecond)
	return result
}

func produce(clients []pulsar.Client, c config) result {
	compression := map[string]pulsar.CompressionType{"none": pulsar.NoCompression, "zstd": pulsar.ZSTD}
	producers := make([]pulsar.Producer, c.Workers)
	for i := range producers {
		producers[i] = must(clients[i%len(clients)].CreateProducer(pulsar.ProducerOptions{
			Topic: c.Topic, MaxPendingMessages: c.InFlight, CompressionType: compression[c.Compression],
			DisableBatching: !c.Batching, BatchingMaxMessages: uint(c.BatchSize),
			BatchingMaxPublishDelay: time.Duration(c.BatchDelayMS) * time.Millisecond,
		}))
	}
	payloads := must(io.ReadAll(os.Stdin))
	sendAll(producers, payloads, c.Warmup, c)
	return sendAll(producers, payloads, c.Messages, c).finish()
}

// Each sender sends its share of the messages in flight, waits until all are acknowledged, and starts over.
func sendAll(producers []pulsar.Producer, payloads []byte, messages int, c config) measurement {
	m := start()
	group := c.InFlight / c.Senders
	done := make(chan []int64)
	for sender := 0; sender < c.Senders; sender++ {
		go func() {
			producer := producers[sender%len(producers)]
			sends := make([]send, group)
			for i := range sends {
				number := sender*group + i
				offset := number * c.Size % len(payloads)
				sends[i] = send{key: fmt.Sprintf("customer-%d", number+1),
					payload: payloads[offset : offset+c.Size], ack: make(chan error, 1)}
			}
			var latency []int64
			for sent := 0; sent < messages/c.Senders; sent += group {
				for i := range sends {
					s := &sends[i]
					s.sampled = (sender+sent+i)%c.LatencyEvery == 0
					if s.sampled {
						s.before = time.Now()
					}
					producer.SendAsync(context.Background(),
						&pulsar.ProducerMessage{Payload: s.payload, Key: s.key, Properties: c.Properties},
						func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) { s.ack <- err })
				}
				for i := range sends {
					s := &sends[i]
					check(<-s.ack)
					if s.sampled {
						latency = append(latency, time.Since(s.before).Microseconds())
					}
				}
			}
			done <- latency
		}()
	}
	for sender := 0; sender < c.Senders; sender++ {
		m.latency = append(m.latency, <-done...)
	}
	return m
}

type send struct {
	key     string
	payload []byte
	ack     chan error
	sampled bool
	before  time.Time
}
