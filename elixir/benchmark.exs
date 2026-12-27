defmodule Measurement do
  @moduledoc false
  defstruct [:started, :cpu, per_second: %{}, latency: %{}]

  def start, do: %__MODULE__{cpu: cpu_us(), started: now()}

  def count(m, messages) do
    second = div(now() - m.started, 1_000_000)
    %{m | per_second: Map.update(m.per_second, second, messages, &(&1 + messages))}
  end

  def latency(m, us), do: %{m | latency: Map.update(m.latency, us, 1, &(&1 + 1))}

  def merge(a, b) do
    add = fn _key, x, y -> x + y end
    %{a | per_second: Map.merge(a.per_second, b.per_second, add), latency: Map.merge(a.latency, b.latency, add)}
  end

  def finish(m) do
    %{
      version: to_string(Application.spec(:pulsar, :vsn)),
      duration_us: now() - m.started,
      cpu_us: cpu_us() - m.cpu,
      memory_peak: "/sys/fs/cgroup/memory.peak" |> File.read!() |> String.trim() |> String.to_integer(),
      per_second: m.per_second,
      latency_us: m.latency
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

  def init(config, _context), do: {:ok, %{config: config, seen: 0, measurement: nil}}

  def handle_message(message, %{config: c} = state) do
    true = byte_size(message.payload) == c["size"]
    state = %{state | seen: state.seen + 1}
    measured = state.seen - c["warmup"]

    cond do
      measured == 0 ->
        {:ok, %{state | measurement: Measurement.start()}}

      measured > 0 and rem(measured, 100) == 0 ->
        measurement = Measurement.count(state.measurement, 100)
        if measured == c["messages"], do: send(c.parent, {:result, Measurement.finish(measurement)})
        {:ok, %{state | measurement: measurement}}

      true ->
        {:ok, state}
    end
  end
end

defmodule Benchmark do
  @moduledoc false
  def run(%{"operation" => "consumer"} = c) do
    queue = c["receiver_queue"]

    {:ok, _consumer} =
      Pulsar.Consumer.start(c["topic"], c["subscription"], Drain,
        subscription_type: :shared,
        initial_position: :earliest,
        flow_initial: queue,
        flow_threshold: div(queue, 2),
        flow_refill: div(queue, 2),
        init_args: Map.put(c, :parent, self())
      )

    receive do: ({:result, result} -> result)
  end

  def run(%{"operation" => "producer"} = c) do
    {:ok, _producer} =
      Pulsar.Producer.start(c["topic"],
        name: :producer,
        batch_enabled: c["batching"],
        batch_size: c["batch_size"],
        flush_interval: c["batch_delay_ms"],
        compression: String.to_existing_atom(c["compression"]),
        max_pending_messages: c["concurrency"]
      )

    :ok = Pulsar.Producer.await_ready(:producer, timeout: 60_000)
    send_all(c["warmup"], c)
    c["messages"] |> send_all(c) |> Measurement.finish()
  end

  # Each of the concurrent senders waits for its message to be acknowledged before sending the next.
  defp send_all(messages, c) do
    payload = :binary.copy(<<0>>, c["size"])
    measurement = Measurement.start()

    1..c["concurrency"]
    |> Enum.map(fn _ ->
      Task.async(fn ->
        Enum.reduce(1..div(messages, c["concurrency"]), measurement, fn _, m ->
          before = Measurement.now()
          {:ok, _id} = Pulsar.Producer.send(:producer, payload)
          m |> Measurement.latency(Measurement.now() - before) |> Measurement.count(1)
        end)
      end)
    end)
    |> Task.await_many(:infinity)
    |> Enum.reduce(measurement, &Measurement.merge(&2, &1))
  end
end

Logger.configure(level: :warning)
[config] = System.argv()
{:ok, _client} = Pulsar.Client.start_link(host: "pulsar://pulsar:6650")
config |> JSON.decode!() |> Benchmark.run() |> JSON.encode!() |> IO.puts()
