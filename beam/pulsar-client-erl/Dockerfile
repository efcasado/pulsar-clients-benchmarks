# The build plugin of a dependency, snappyer, does not compile on Erlang/OTP 27 or newer.
FROM elixir:1.19.5-otp-26-slim
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
ARG CLIENT_VERSION=2.1.3
# mix.exs reads it when the client starts too.
ENV CLIENT_VERSION=$CLIENT_VERSION
COPY mix.exs ./
RUN mix deps.get && mix compile
COPY client.exs ./
# The part of the program that all Elixir and Erlang clients share.
COPY --from=main-elixir benchmark.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
