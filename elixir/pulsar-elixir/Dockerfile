FROM elixir:1.20.5-otp-29-slim
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
COPY --from=pulsar_elixir mix.exs /pulsar_elixir/
COPY --from=pulsar_elixir lib /pulsar_elixir/lib
COPY pulsar-elixir/mix.exs pulsar-elixir/mix.lock ./
RUN mix deps.get && mix compile
COPY benchmark.exs pulsar-elixir/client.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
