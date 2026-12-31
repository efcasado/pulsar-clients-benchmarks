Code.require_file("benchmark.exs")

defmodule Drain do
  @moduledoc false
  use Pulsar.Consumer.Callback

  def init(on_message, _context), do: {:ok, on_message}

  def handle_message(message, on_message) do
    on_message.(message.payload, Pulsar.Message.properties(message))
    {:ok, on_message}
  end
end

defmodule Client do
  @moduledoc false
  def version, do: Application.spec(:pulsar, :vsn)

  def consume(c, on_message) do
    queue = c["receiver_queue"]
    start_clients(c)

    for worker <- 1..c["workers"] do
      {:ok, _consumer} =
        Pulsar.Consumer.start(c["topic"], c["subscription"], Drain,
          name: :"consumer_#{worker}",
          client: client(worker, c),
          subscription_type: :shared,
          flow_initial: queue,
          flow_threshold: div(queue, 2),
          flow_refill: div(queue, 2),
          ack_buffer_size: c["ack_group_size"],
          ack_flush_interval_ms: c["ack_delay_ms"],
          batch_index_ack_enabled: c["batch_index_ack"],
          init_args: on_message
        )
    end
  end

  def produce(c) do
    start_clients(c)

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
          max_pending_messages: c["in_flight"]
        )

      :ok = Pulsar.Producer.await_ready(producer, client: client, timeout: 60_000)
      {producer, client}
    end
  end

  def send_async({producer, client}, message) do
    Pulsar.Producer.send_async(producer, message.payload,
      client: client,
      partition_key: message.key,
      properties: message.properties
    )
  end

  def await(ref), do: Pulsar.Producer.await(ref)

  # A client opens one connection to the broker.
  defp start_clients(c) do
    for n <- 1..c["connections"] do
      {:ok, _client} = Pulsar.Client.start_link(name: client(n, c), host: "pulsar://pulsar:6650")
    end
  end

  defp client(worker, c), do: :"client_#{rem(worker, c["connections"])}"
end

Benchmark.run(Client)
