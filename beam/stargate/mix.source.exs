defmodule PulsarClientsBenchmark.MixProject do
  use Mix.Project

  def project do
    [
      app: :pulsar_clients_benchmark,
      version: "0.1.0",
      deps: [
        {:stargate, path: "/client"},
        {:jason, "~> 1.4"}
      ]
    ]
  end
end
