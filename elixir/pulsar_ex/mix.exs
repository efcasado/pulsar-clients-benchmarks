defmodule PulsarClientsBenchmark.MixProject do
  use Mix.Project

  def project do
    [
      app: :pulsar_clients_benchmark,
      version: "0.1.0",
      deps: [{:pulsar_ex, System.fetch_env!("PULSAR_EX")}, {:jason, "~> 1.4"}]
    ]
  end
end
