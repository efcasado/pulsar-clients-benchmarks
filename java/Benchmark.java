import com.google.gson.Gson;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.*;

public final class Benchmark {
  record Config(String operation, String topic, String subscription, int messages, int warmup, int size,
                int concurrency, int receiver_queue, boolean batching, int batch_size, int batch_delay_ms,
                String compression, int latency_every) {}

  record Result(String version, long duration_us, long cpu_us, long memory_peak,
                Map<Long, Integer> per_second, List<Long> latency_us) {}

  static final class Measurement {
    final long cpu = cpuUs();
    final long started = System.nanoTime();
    final Map<Long, Integer> perSecond = new HashMap<>();
    final List<Long> latency = new ArrayList<>();

    void count(int messages) {
      perSecond.merge((System.nanoTime() - started) / 1_000_000_000, messages, Integer::sum);
    }

    Result finish() {
      return new Result(PulsarClient.class.getPackage().getImplementationVersion(),
          (System.nanoTime() - started) / 1_000, cpuUs() - cpu,
          Long.parseLong(read("memory.peak").strip()), perSecond, latency);
    }

    static long cpuUs() {
      return Long.parseLong(read("cpu.stat").lines().findFirst().orElseThrow().split(" ")[1]);
    }

    static String read(String file) {
      try {
        return Files.readString(Path.of("/sys/fs/cgroup", file));
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    Gson json = new Gson();
    Config c = json.fromJson(args[0], Config.class);
    try (PulsarClient client = PulsarClient.builder().serviceUrl("pulsar://pulsar:6650").build()) {
      System.out.println(json.toJson(c.operation.equals("consumer") ? consume(client, c) : produce(client, c)));
    }
  }

  static Result consume(PulsarClient client, Config c) throws Exception {
    try (Consumer<byte[]> consumer = client.newConsumer().topic(c.topic).subscriptionName(c.subscription)
        .subscriptionType(SubscriptionType.Shared)
        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
        .receiverQueueSize(c.receiver_queue).subscribe()) {
      for (int i = 0; i < c.warmup; i++) receive(consumer, c);
      Measurement m = new Measurement();
      for (int i = 1; i <= c.messages; i++) {
        receive(consumer, c);
        if (i % 100 == 0) m.count(100);
      }
      return m.finish();
    }
  }

  static void receive(Consumer<byte[]> consumer, Config c) throws Exception {
    Message<byte[]> message = consumer.receive();
    if (message.getData().length != c.size) throw new IllegalStateException("unexpected payload size");
    consumer.acknowledge(message);
  }

  static Result produce(PulsarClient client, Config c) throws Exception {
    try (Producer<byte[]> producer = client.newProducer().topic(c.topic)
        .maxPendingMessages(c.concurrency).enableBatching(c.batching).batchingMaxMessages(c.batch_size)
        .batchingMaxPublishDelay(c.batch_delay_ms, TimeUnit.MILLISECONDS)
        .compressionType(CompressionType.valueOf(c.compression.toUpperCase())).create()) {
      sendAll(producer, c.warmup, c);
      return sendAll(producer, c.messages, c).finish();
    }
  }

  // Each of the concurrent senders waits for its message to be acknowledged before sending the next.
  static Measurement sendAll(Producer<byte[]> producer, int messages, Config c) throws Exception {
    byte[] payload = new byte[c.size];
    Measurement m = new Measurement();
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      List<Future<?>> senders = new ArrayList<>();
      for (int s = 0; s < c.concurrency; s++) {
        int sender = s;
        senders.add(executor.submit(() -> {
          List<Long> latency = new ArrayList<>();
          for (int i = 0; i < messages / c.concurrency; i++) {
            boolean sampled = (sender + i) % c.latency_every == 0;
            long before = sampled ? System.nanoTime() : 0;
            producer.sendAsync(payload).get();
            if (sampled) latency.add((System.nanoTime() - before) / 1_000);
          }
          synchronized (m) {
            m.latency.addAll(latency);
          }
          return null;
        }));
      }
      for (Future<?> sent : senders) sent.get();
    }
    return m;
  }
}
