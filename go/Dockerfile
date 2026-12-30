FROM golang:1.26-bookworm AS build
ARG PULSAR_GO=0.21.0
WORKDIR /app
COPY go.mod main.go ./
# The client pins the versions of its own dependencies.
RUN go get github.com/apache/pulsar-client-go/pulsar@v$PULSAR_GO && go build -o /benchmark .

FROM debian:bookworm-slim
COPY --from=build /benchmark /benchmark
ENTRYPOINT ["/benchmark"]
