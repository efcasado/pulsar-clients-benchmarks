import com.google.gson.Gson;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.client.api.*;

public final class Benchmark {
  record Config(String operation, String topic, String subscription, int messages, int warmup, int size,
                int senders, int in_flight, int receiver_queue, int ack_group_size, int ack_delay_ms,
                boolean batch_index_ack, boolean batching, int batch_size, int batch_delay_ms,
                String compression, int latency_every, int workers, int connections,
                Map<String, String> properties) {}

  record Result(String version, long duration_us, long cpu_us, long memory_peak,
                List<Long> latency_us) {}

  static final class Measurement {
    final long cpu = cpuUs();
    final long started = System.nanoTime();
    final List<Long> latency = new ArrayList<>();

    Result finish() {
      return new Result(PulsarClient.class.getPackage().getImplementationVersion(),
          (System.nanoTime() - started) / 1_000, cpuUs() - cpu,
          Long.parseLong(read("memory.peak").strip()), latency);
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
    // Workers have a client each if there are enough connections. A client opens one connection to the broker.
    // Partitions choose among several at random, so to get one each they must not share any, which is what 0 means.
    int connectionsPerBroker = c.connections > c.workers ? 0 : 1;
    List<PulsarClient> clients = new ArrayList<>();
    for (int i = 0; i < Math.min(c.workers, c.connections); i++) {
      clients.add(PulsarClient.builder().serviceUrl("pulsar://pulsar:6650")
          .connectionsPerBroker(connectionsPerBroker).build());
    }
    System.out.println(json.toJson(c.operation.equals("consumer") ? consume(clients, c) : produce(clients, c)));
    System.exit(0);
  }

  static Result consume(List<PulsarClient> clients, Config c) throws Exception {
    List<Consumer<byte[]>> consumers = new ArrayList<>();
    for (int i = 0; i < c.workers; i++) {
      consumers.add(clients.get(i % clients.size()).newConsumer().topic(c.topic).subscriptionName(c.subscription)
          .subscriptionType(SubscriptionType.Shared)
          .receiverQueueSize(c.receiver_queue)
          .maxAcknowledgmentGroupSize(c.ack_group_size).acknowledgmentGroupTime(c.ack_delay_ms, TimeUnit.MILLISECONDS)
          .enableBatchIndexAcknowledgment(c.batch_index_ack).subscribe());
    }
    AtomicInteger handled = new AtomicInteger();
    CountDownLatch warm = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(1);
    for (Consumer<byte[]> consumer : consumers) {
      new Thread(() -> {
        try {
          while (true) {
            Message<byte[]> message = consumer.receive();
            if (message.getData().length != c.size || message.getProperties().size() != c.properties.size()) {
              throw new IllegalStateException("unexpected message");
            }
            consumer.acknowledge(message);
            int count = handled.incrementAndGet();
            if (count == c.warmup) warm.countDown();
            if (count == c.warmup + c.messages) done.countDown();
          }
        } catch (Exception e) {
          e.printStackTrace();
          System.exit(1);
        }
      }).start();
    }
    warm.await();
    Measurement m = new Measurement();
    done.await();
    Result result = m.finish();
    // Send the last acknowledgements, or Pulsar may redeliver their messages while the consumers disconnect.
    Thread.sleep(2 * c.ack_delay_ms);
    return result;
  }

  static Result produce(List<PulsarClient> clients, Config c) throws Exception {
    List<Producer<byte[]>> producers = new ArrayList<>();
    for (int i = 0; i < c.workers; i++) {
      producers.add(clients.get(i % clients.size()).newProducer().topic(c.topic)
          .maxPendingMessages(c.in_flight).enableBatching(c.batching).batchingMaxMessages(c.batch_size)
          .batchingMaxPublishDelay(c.batch_delay_ms, TimeUnit.MILLISECONDS)
          .compressionType(CompressionType.valueOf(c.compression.toUpperCase())).create());
    }
    byte[] payloads = System.in.readAllBytes();
    sendAll(producers, payloads, c.warmup, c);
    return sendAll(producers, payloads, c.messages, c).finish();
  }

  // Each sender sends its share of the messages in flight, waits until all are acknowledged, and starts over.
  static Measurement sendAll(List<Producer<byte[]>> producers, byte[] payloads, int messages, Config c)
      throws Exception {
    Measurement m = new Measurement();
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      List<Future<?>> senders = new ArrayList<>();
      for (int s = 0; s < c.senders; s++) {
        int sender = s;
        senders.add(executor.submit(() -> {
          List<Long> latency =
              send(producers.get(sender % producers.size()), sender, payloads, messages / c.senders, c);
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

  static List<Long> send(Producer<byte[]> producer, int sender, byte[] payloads, int messages, Config c)
      throws Exception {
    int group = c.in_flight / c.senders;
    String[] keys = new String[group];
    byte[][] values = new byte[group][];
    for (int i = 0; i < group; i++) {
      int number = sender * group + i;
      int offset = number * c.size % payloads.length;
      keys[i] = "customer-" + (number + 1);
      values[i] = Arrays.copyOfRange(payloads, offset, offset + c.size);
    }
    List<CompletableFuture<MessageId>> acks = new ArrayList<>(group);
    long[] before = new long[group];
    List<Long> latency = new ArrayList<>();
    for (int sent = 0; sent < messages; sent += group) {
      for (int i = 0; i < group; i++) {
        if ((sender + sent + i) % c.latency_every == 0) before[i] = System.nanoTime();
        acks.add(producer.newMessage().key(keys[i]).properties(c.properties).value(values[i]).sendAsync());
      }
      for (int i = 0; i < group; i++) {
        acks.get(i).get();
        if ((sender + sent + i) % c.latency_every == 0) latency.add((System.nanoTime() - before[i]) / 1_000);
      }
      acks.clear();
    }
    return latency;
  }
}
