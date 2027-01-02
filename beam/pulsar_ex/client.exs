Code.require_file("benchmark.exs")

defmodule Drain do
  @moduledoc false
  use PulsarEx.Consumer

  @impl PulsarEx.ConsumerCallback
  def handle_messages(messages, _consumer) do
    on_message = :persistent_term.get(__MODULE__)

    for message <- messages do
      on_message.(message.payload, message.properties)
      :ok
    end
  end
end

defmodule Client do
  @moduledoc false
  def version, do: Application.spec(:pulsar_ex, :vsn)

  # It groups acknowledgements for a second, the shortest it takes.
  def consume(c, on_message) do
    :persistent_term.put(Drain, on_message)

    :ok =
      PulsarEx.start_consumer(c["topic"], c["subscription"], Drain,
        num_consumers: 1,
        receiving_queue_size: c["receiver_queue"],
        # The shortest it takes. The interval limits its throughput: at the default of 50 ms, it is less than half.
        poll_interval: 10
      )
  end

  # The first message starts the producer.
  def produce(c) do
    options = [
      num_producers: 1,
      batch_enabled: c["batching"],
      batch_size: c["batch_size"],
      # It waits for 10 ms at least.
      flush_interval: c["batch_delay_ms"],
      max_queue_size: c["in_flight"]
    ]

    [{c["topic"], options}]
  end

  def send_async({topic, options}, message),
    do: PulsarEx.produce(topic, message.payload, [partition_key: message.key], options)

  def await(id), do: {:ok, id}
end

Benchmark.run(Client)
