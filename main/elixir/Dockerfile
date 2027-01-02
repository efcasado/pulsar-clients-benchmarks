FROM elixir:1.20.5-otp-29-slim
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
ARG CLIENT_VERSION=4.1.3
# mix.exs reads it when the client starts too.
ENV CLIENT_VERSION=$CLIENT_VERSION
COPY mix.exs ./
RUN mix deps.get && mix compile
COPY benchmark.exs client.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
