FROM elixir:1.20.5-otp-29-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
ARG STARGATE=0.3.0
# mix.exs reads it when the client starts too.
ENV STARGATE=$STARGATE
COPY stargate/mix.exs ./
RUN mix deps.get && mix compile
COPY benchmark.exs stargate/client.exs ./
ENTRYPOINT ["mix", "run", "--no-compile", "client.exs"]
