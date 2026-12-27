Code.require_file("benchmark.exs")

defmodule Drain do
  @moduledoc false
  use PulsarEx.Consumer

  @impl PulsarEx.ConsumerCallback
  def handle_messages(messages, _consumer) do
    on_payload = :persistent_term.get(__MODULE__)

    for message <- messages do
      on_payload.(message.payload)
      :ok
    end
  end
end

defmodule Client do
  @moduledoc false
  def version, do: Application.spec(:pulsar_ex, :vsn)

  def consume(c, on_payload) do
    :persistent_term.put(Drain, on_payload)

    for cluster <- clusters(c) do
      :ok =
        PulsarEx.Cluster.start_consumer(cluster, c["topic"], c["subscription"], Drain,
          num_consumers: div(c["workers"], c["connections"]),
          receiving_queue_size: c["receiver_queue"],
          # The shortest it takes. The interval limits its throughput: at the default of 50 ms, it is less than half.
          poll_interval: 10
        )
    end
  end

  # The first message starts a pool of producers.
  def produce(c) do
    options = [
      num_producers: div(c["workers"], c["connections"]),
      batch_enabled: c["batching"],
      batch_size: c["batch_size"],
      flush_interval: c["batch_delay_ms"],
      max_queue_size: c["concurrency"]
    ]

    for cluster <- clusters(c), do: {cluster, c["topic"], options}
  end

  def send({cluster, topic, options}, payload), do: PulsarEx.Cluster.produce(cluster, topic, payload, [], options)

  # From config.exs. Each opens one connection to the broker, when it is first used.
  defp clusters(c), do: Enum.take(["client_1", "client_2"], c["connections"])
end

Benchmark.run(Client)
