defmodule PulsarClientsBenchmark.MixProject do
  use Mix.Project

  def project do
    [
      app: :pulsar_clients_benchmark,
      version: "0.1.0",
      deps: [
        {:pulsar, git: "https://github.com/emqx/pulsar-client-erl.git", tag: System.fetch_env!("PULSAR_CLIENT_ERL")},
        # Its mix.exs asks for a Git tag that does not exist, and for another source than its dependencies do.
        {:crc32cer, "0.1.12", override: true},
        {:snabbkaffe, "1.0.10", override: true},
        # The version that it asks for does not build on Erlang/OTP 29. Nothing here uses it.
        {:snappyer, "1.2.10", override: true},
        {:jason, "~> 1.4"}
      ]
    ]
  end
end
