Code.require_file("benchmark.exs")

defmodule Drain do
  @moduledoc false
  def init(_topic, on_message), do: {:ok, on_message}

  # It does not pass on the properties. Each batch is acknowledged on its own.
  def handle_message(_message, payloads, on_message) do
    Enum.each(payloads, &on_message.(&1, %{}))
    {:ok, :Individual, on_message}
  end
end

defmodule Client do
  @moduledoc false
  def version, do: Application.spec(:pulsar, :vsn)

  def consume(c, on_message) do
    start_client()

    {:ok, _consumers} =
      :pulsar.ensure_supervised_consumers(:client, String.to_charlist(c["topic"]), %{
        name: :consumer,
        subscription: c["subscription"],
        sub_type: :Shared,
        flow: c["receiver_queue"],
        cb_module: Drain,
        cb_init_args: on_message
      })
  end

  # It sends the messages that are waiting, up to a batch of them, without a delay to collect more.
  def produce(c) do
    batch_size = if c["batching"], do: c["batch_size"], else: 1
    start_client()

    {:ok, producers} =
      :pulsar.ensure_supervised_producers(:client, String.to_charlist(c["topic"]), %{
        name: :producer,
        batch_size: batch_size,
        max_inflight: div(c["in_flight"], batch_size)
      })

    [producers]
  end

  def send_async(producers, message),
    do: :pulsar.send_sync(producers, [%{key: message.key, value: message.payload}], :infinity)

  def await(receipt), do: {:ok, receipt}

  defp start_client do
    {:ok, _client} = :pulsar.ensure_supervised_client(:client, [~c"pulsar://pulsar:6650"], %{})
  end
end

Benchmark.run(Client)
