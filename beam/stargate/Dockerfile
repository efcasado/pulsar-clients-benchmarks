# A dependency, websockex, does not build on Elixir 1.20.
FROM elixir:1.19.5-otp-28-slim
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
ARG CLIENT_VERSION=0.3.0
# mix.exs reads it when the client starts too.
ENV CLIENT_VERSION=$CLIENT_VERSION
COPY mix.exs ./
RUN mix deps.get && mix compile
COPY client.exs ./
# The part of the program that all Elixir and Erlang clients share.
COPY --from=main-elixir benchmark.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
