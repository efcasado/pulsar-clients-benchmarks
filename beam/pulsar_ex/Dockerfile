# The newest Elixir that pulsar_ex supports.
FROM elixir:1.15.8-otp-26-slim
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
ARG CLIENT_VERSION=0.15.0
# mix.exs reads it when the client starts too.
ENV CLIENT_VERSION=$CLIENT_VERSION
COPY config config
COPY mix.exs ./
RUN mix deps.get && mix compile
COPY client.exs ./
# The part of the program that all Elixir and Erlang clients share.
COPY --from=main-elixir benchmark.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
