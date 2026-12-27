Code.require_file("benchmark.exs")

defmodule Drain do
  @moduledoc false
  def init(_topic, on_payload), do: {:ok, on_payload}

  def handle_message(_message, payloads, on_payload) do
    Enum.each(payloads, on_payload)
    {:ok, :Individual, on_payload}
  end
end

defmodule Client do
  @moduledoc false
  def version, do: Application.spec(:pulsar, :vsn)

  # Every producer and consumer opens a connection of its own, for each partition.
  def consume(c, on_payload) do
    start_client()

    for worker <- 1..c["workers"] do
      {:ok, _consumers} =
        :pulsar.ensure_supervised_consumers(:client, String.to_charlist(c["topic"]), %{
          name: :"consumer_#{worker}",
          subscription: c["subscription"],
          sub_type: :Shared,
          flow: c["receiver_queue"],
          cb_module: Drain,
          cb_init_args: on_payload
        })
    end
  end

  # It sends the messages that are waiting, up to a batch of them, without a delay to collect more.
  def produce(c) do
    batch_size = if c["batching"], do: c["batch_size"], else: 1
    start_client()

    for worker <- 1..c["workers"] do
      {:ok, producers} =
        :pulsar.ensure_supervised_producers(:client, String.to_charlist(c["topic"]), %{
          name: :"producer_#{worker}",
          batch_size: batch_size,
          max_inflight: div(c["concurrency"], batch_size)
        })

      producers
    end
  end

  def send(producers, payload), do: :pulsar.send_sync(producers, [%{key: :undefined, value: payload}], :infinity)

  defp start_client do
    {:ok, _client} = :pulsar.ensure_supervised_client(:client, [~c"pulsar://pulsar:6650"], %{})
  end
end

Benchmark.run(Client)
