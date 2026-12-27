defmodule Measurement do
  @moduledoc false
  defstruct [:started, :cpu]

  def start, do: %__MODULE__{cpu: cpu_us(), started: now()}

  def finish(m, latency \\ []) do
    %{
      version: to_string(Application.spec(:pulsar, :vsn)),
      duration_us: now() - m.started,
      cpu_us: cpu_us() - m.cpu,
      memory_peak: "/sys/fs/cgroup/memory.peak" |> File.read!() |> String.trim() |> String.to_integer(),
      latency_us: latency
    }
  end

  def now, do: System.monotonic_time(:microsecond)

  defp cpu_us do
    ["usage_usec", us | _] = "/sys/fs/cgroup/cpu.stat" |> File.read!() |> String.split()
    String.to_integer(us)
  end
end

defmodule Drain do
  @moduledoc false
  use Pulsar.Consumer.Callback

  def init(state, _context), do: {:ok, state}

  def handle_message(message, %{size: size, warmup: warmup, total: total} = state) do
    ^size = byte_size(message.payload)

    case :atomics.add_get(state.handled, 1, 1) do
      ^warmup -> send(state.parent, :warm)
      ^total -> send(state.parent, :done)
      _ -> :ok
    end

    {:ok, state}
  end
end

defmodule Benchmark do
  @moduledoc false
  def run(%{"operation" => "consumer"} = c) do
    queue = c["receiver_queue"]

    state = %{
      size: c["size"],
      warmup: c["warmup"],
      total: c["warmup"] + c["messages"],
      handled: :atomics.new(1, []),
      parent: self()
    }

    for worker <- 1..c["workers"] do
      {:ok, _consumer} =
        Pulsar.Consumer.start(c["topic"], c["subscription"], Drain,
          name: :"consumer_#{worker}",
          client: client(worker, c),
          subscription_type: :shared,
          initial_position: :earliest,
          flow_initial: queue,
          flow_threshold: div(queue, 2),
          flow_refill: div(queue, 2),
          init_args: state
        )
    end

    receive do: (:warm -> :ok)
    measurement = Measurement.start()
    receive do: (:done -> Measurement.finish(measurement))
  end

  def run(%{"operation" => "producer"} = c) do
    producers =
      for worker <- 1..c["workers"] do
        producer = :"producer_#{worker}"
        client = client(worker, c)

        {:ok, _producer} =
          Pulsar.Producer.start(c["topic"],
            name: producer,
            client: client,
            batch_enabled: c["batching"],
            batch_size: c["batch_size"],
            flush_interval: c["batch_delay_ms"],
            compression: String.to_existing_atom(c["compression"]),
            max_pending_messages: c["concurrency"]
          )

        :ok = Pulsar.Producer.await_ready(producer, client: client, timeout: 60_000)
        {producer, client}
      end

    size = c["size"]
    payloads = for <<payload::binary-size(^size) <- IO.binread(:stdio, :eof)>>, do: payload
    senders = Enum.zip([1..c["concurrency"], Stream.cycle(producers), Stream.cycle(payloads)])

    send_all(c["warmup"], senders, c)
    measurement = Measurement.start()
    latency = send_all(c["messages"], senders, c)
    Measurement.finish(measurement, latency)
  end

  def client(worker, c), do: :"client_#{rem(worker, c["connections"])}"

  # Each of the concurrent senders waits for its message to be acknowledged before sending the next.
  defp send_all(messages, senders, c) do
    latency_every = c["latency_every"]

    senders
    |> Enum.map(fn {sender, {producer, client}, payload} ->
      Task.async(fn ->
        Enum.reduce(1..div(messages, c["concurrency"]), [], fn i, latency ->
          if rem(sender + i, latency_every) == 0 do
            before = Measurement.now()
            {:ok, _id} = Pulsar.Producer.send(producer, payload, client: client)
            [Measurement.now() - before | latency]
          else
            {:ok, _id} = Pulsar.Producer.send(producer, payload, client: client)
            latency
          end
        end)
      end)
    end)
    |> Task.await_many(:infinity)
    |> Enum.concat()
  end
end

Logger.configure(level: :warning)
[config] = System.argv()
config = JSON.decode!(config)

# A client opens one connection to the broker.
for n <- 1..config["connections"] do
  {:ok, _client} = Pulsar.Client.start_link(name: Benchmark.client(n, config), host: "pulsar://pulsar:6650")
end

config |> Benchmark.run() |> JSON.encode!() |> IO.puts()
