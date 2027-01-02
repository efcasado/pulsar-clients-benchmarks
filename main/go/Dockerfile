FROM golang:1.26-bookworm AS build
ARG CLIENT_VERSION=0.21.0
WORKDIR /app
COPY go.mod main.go ./
# The client pins the versions of its own dependencies.
RUN go get github.com/apache/pulsar-client-go/pulsar@v$CLIENT_VERSION && go build -o /benchmark .

FROM debian:bookworm-slim
COPY --from=build /benchmark /benchmark
ENTRYPOINT ["/benchmark"]
