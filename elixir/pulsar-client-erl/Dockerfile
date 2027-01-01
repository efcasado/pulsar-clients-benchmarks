FROM elixir:1.20.5-otp-29-slim
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
ARG PULSAR_CLIENT_ERL=2.1.3
# mix.exs reads it when the client starts too.
ENV PULSAR_CLIENT_ERL=$PULSAR_CLIENT_ERL
COPY pulsar-client-erl/mix.exs ./
RUN mix deps.get && mix compile
COPY benchmark.exs pulsar-client-erl/client.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
