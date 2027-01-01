defmodule PulsarClientsBenchmark.MixProject do
  use Mix.Project

  def project do
    [
      app: :pulsar_clients_benchmark,
      version: "0.1.0",
      deps: [
        {:stargate, System.fetch_env!("STARGATE")},
        # The version that it asks for does not build on Elixir 1.20.
        {:websockex, "0.5.2", override: true},
        {:jason, "~> 1.4"}
      ]
    ]
  end
end
