defmodule Benchmark do
  @moduledoc """
  Measures an Elixir or Erlang client, through a module with these functions:

    * `version()`
    * `consume(config, on_message)` starts the consumers, which pass each payload and its properties to `on_message`
    * `produce(config)` starts the producers, and returns one or more to share the senders among
    * `send_async(producer, message)` sends a payload with a key and properties, and returns a reference
    * `await(reference)` waits for the acknowledgement

  In the scenarios for all clients of the BEAM, each sender has one message in flight. There, `send_async` can wait for
  the acknowledgement itself, and `await` return at once.
  """

  def run(client) do
    Logger.configure(level: :warning)
    [config] = System.argv()
    config = config |> Jason.decode!() |> Map.update!("topic", &"persistent://public/default/#{&1}")
    config |> run(client) |> Map.put(:version, to_string(client.version())) |> Jason.encode!() |> IO.puts()
  end

  defp run(%{"operation" => "consumer", "size" => size, "warmup" => warmup, "messages" => messages} = c, client) do
    handled = :atomics.new(1, [])
    total = warmup + messages
    parent = self()

    client.consume(c, fn payload, properties ->
      if byte_size(payload) != size or map_size(properties) != map_size(c["properties"]), do: raise("unexpected message")

      case :atomics.add_get(handled, 1, 1) do
        ^warmup -> send(parent, :warm)
        ^total -> send(parent, :done)
        _ -> :ok
      end
    end)

    receive do: (:warm -> :ok)
    start = start()
    receive do: (:done -> :ok)
    result = finish(start, [])
    # Send the last acknowledgements, or Pulsar may redeliver their messages while the consumers disconnect.
    Process.sleep(2 * c["ack_delay_ms"])
    result
  end

  defp run(%{"operation" => "producer", "size" => size} = c, client) do
    payloads = IO.binread(:stdio, :eof)
    payloads = for i <- 0..(div(byte_size(payloads), size) - 1), do: binary_part(payloads, i * size, size)
    producers = client.produce(c)

    messages =
      for {number, payload} <- Enum.zip(1..c["in_flight"], Stream.cycle(payloads)),
          do: %{payload: payload, key: "customer-#{number}", properties: c["properties"]}

    groups = Enum.chunk_every(messages, div(c["in_flight"], c["senders"]))
    senders = Enum.zip([1..c["senders"], Stream.cycle(producers), groups])

    send_all(c["warmup"], senders, c, client)
    start = start()
    latency = send_all(c["messages"], senders, c, client)
    finish(start, latency)
  end

  # Each sender sends its share of the messages in flight, waits until all are acknowledged, and starts over.
  defp send_all(count, senders, c, client) do
    senders
    |> Enum.map(fn {sender, producer, messages} ->
      Task.async(fn ->
        for group <- 1..div(count, c["in_flight"]),
            latency <- send_group(messages, sender + group * length(messages), producer, c["latency_every"], client),
            do: latency
      end)
    end)
    |> Task.await_many(:infinity)
    |> Enum.concat()
  end

  defp send_group(messages, first, producer, latency_every, client) do
    messages
    |> Enum.with_index(first)
    |> Enum.map(fn {message, number} ->
      before = if rem(number, latency_every) == 0, do: now()
      {:ok, ref} = client.send_async(producer, message)
      {ref, before}
    end)
    |> Enum.flat_map(fn {ref, before} ->
      {:ok, _} = client.await(ref)
      if before, do: [now() - before], else: []
    end)
  end

  defp start, do: {cpu_us(), now()}

  defp finish({cpu, started}, latency) do
    %{
      duration_us: now() - started,
      cpu_us: cpu_us() - cpu,
      memory_peak: "/sys/fs/cgroup/memory.peak" |> File.read!() |> String.trim() |> String.to_integer(),
      latency_us: latency
    }
  end

  defp now, do: System.monotonic_time(:microsecond)

  defp cpu_us do
    ["usage_usec", us | _] = "/sys/fs/cgroup/cpu.stat" |> File.read!() |> String.split()
    String.to_integer(us)
  end
end
