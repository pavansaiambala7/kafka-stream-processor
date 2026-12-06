# Builds the Go producer/consumer binary.
# docker compose runs it twice: once with -mode=producer, once with -mode=consumer.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /out/kafka-stream-processor .

FROM alpine:3.22
RUN adduser -D app
USER app
COPY --from=build /out/kafka-stream-processor /usr/local/bin/kafka-stream-processor
ENTRYPOINT ["kafka-stream-processor"]
