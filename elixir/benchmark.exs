defmodule Benchmark do
  @moduledoc """
  Measures an Elixir or Erlang client, through a module with these functions:

    * `version()`
    * `consume(config, on_message)` starts the consumers, which pass each payload and its properties to `on_message`
    * `produce(config)` starts the producers, and returns one or more to share the senders among
    * `send(producer, message)` sends a payload with a key and properties, and waits for its acknowledgement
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
    receive do: (:done -> finish(start, []))
  end

  defp run(%{"operation" => "producer", "size" => size} = c, client) do
    payloads = IO.binread(:stdio, :eof)
    payloads = for i <- 0..(div(byte_size(payloads), size) - 1), do: binary_part(payloads, i * size, size)
    producers = client.produce(c)

    messages =
      for {sender, payload} <- Enum.zip(1..c["concurrency"], Stream.cycle(payloads)),
          do: %{payload: payload, key: "customer-#{sender}", properties: c["properties"]}

    senders = Enum.zip([1..c["concurrency"], Stream.cycle(producers), messages])

    send_all(c["warmup"], senders, c, client)
    start = start()
    latency = send_all(c["messages"], senders, c, client)
    finish(start, latency)
  end

  # Each of the concurrent senders waits for its message to be acknowledged before sending the next.
  defp send_all(messages, senders, c, client) do
    latency_every = c["latency_every"]

    senders
    |> Enum.map(fn {sender, producer, message} ->
      Task.async(fn ->
        Enum.reduce(1..div(messages, c["concurrency"]), [], fn i, latency ->
          if rem(sender + i, latency_every) == 0 do
            before = now()
            {:ok, _} = client.send(producer, message)
            [now() - before | latency]
          else
            {:ok, _} = client.send(producer, message)
            latency
          end
        end)
      end)
    end)
    |> Task.await_many(:infinity)
    |> Enum.concat()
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
