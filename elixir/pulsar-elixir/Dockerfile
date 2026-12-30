FROM elixir:1.20.5-otp-29-slim
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
ARG PULSAR_ELIXIR=4.1.0
# mix.exs reads it when the client starts too.
ENV PULSAR_ELIXIR=$PULSAR_ELIXIR
COPY pulsar-elixir/mix.exs ./
RUN mix deps.get && mix compile
COPY benchmark.exs pulsar-elixir/client.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
