defmodule PulsarClientsBenchmark.MixProject do
  use Mix.Project

  def project do
    [
      app: :pulsar_clients_benchmark,
      version: "0.1.0",
      deps: [
        # Its mix.exs asks for a Git tag of crc32cer that does not exist. Its rebar.config does not.
        {:pulsar,
         git: "https://github.com/emqx/pulsar-client-erl.git",
         tag: System.fetch_env!("CLIENT_VERSION"),
         manager: :rebar3},
        {:jason, "~> 1.4"}
      ]
    ]
  end
end
