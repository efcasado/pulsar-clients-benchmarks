import Config

config :pulsar_ex,
  clusters: [
    [cluster_name: "client_1", brokers: ["pulsar"], port: 6650],
    [cluster_name: "client_2", brokers: ["pulsar"], port: 6650]
  ]
