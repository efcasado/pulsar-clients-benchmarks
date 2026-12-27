# The newest Elixir that pulsar_ex supports.
FROM elixir:1.15.8-otp-26-slim
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
COPY pulsar_ex/config config
COPY pulsar_ex/mix.exs pulsar_ex/mix.lock ./
RUN mix deps.get && mix compile
COPY benchmark.exs pulsar_ex/client.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
