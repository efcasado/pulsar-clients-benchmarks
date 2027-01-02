Code.require_file("benchmark.exs")

defmodule Drain do
  @moduledoc false
  use Stargate.Receiver.MessageHandler

  def init(on_message), do: {:ok, on_message}

  def handle_message(message, on_message) do
    on_message.(message.payload, message.properties)
    {:ack, on_message}
  end
end

defmodule Client do
  @moduledoc """
  Uses the WebSocket API of Pulsar, which runs in the broker. It forms the batches and groups the acknowledgements.
  """
  def version, do: Application.spec(:stargate, :vsn)

  def consume(c, on_message) do
    start(c,
      consumer: [
        subscription: c["subscription"],
        handler: Drain,
        handler_init_args: on_message,
        query_params: %{subscription_type: :shared, queue_size: c["receiver_queue"]}
      ]
    )
  end

  def produce(c) do
    start(c,
      producer: [
        query_params: %{
          batch_enabled: c["batching"],
          batch_max_msg: c["batch_size"],
          batch_max_delay: c["batch_delay_ms"],
          max_pending_msg: c["in_flight"]
        }
      ]
    )

    [Stargate.registry_key("public", "default", topic(c))]
  end

  def send_async(producer, message) do
    :ok = Stargate.produce(producer, %{"payload" => message.payload, "key" => message.key})
    {:ok, :acknowledged}
  end

  def await(:acknowledged), do: {:ok, :acknowledged}

  defp start(c, [{role, options}]) do
    options = [tenant: "public", namespace: "default", topic: topic(c)] ++ options
    {:ok, _supervisor} = Stargate.Supervisor.start_link([{:host, [pulsar: 8080]}, {role, options}])
  end

  defp topic(c), do: Path.basename(c["topic"])
end

Benchmark.run(Client)
