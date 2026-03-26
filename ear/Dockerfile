# Build stage
FROM golang:1.24-alpine AS builder

RUN apk add --no-cache git

WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .

RUN CGO_ENABLED=0 go build -o /bin/media-monitor .

# Runtime stage
FROM alpine:3.19

RUN apk add --no-cache ffmpeg

COPY --from=builder /bin/media-monitor /usr/local/bin/media-monitor
COPY stations.json /etc/media-monitor/stations.json

RUN mkdir -p /data/samples

ENTRYPOINT ["media-monitor"]
CMD ["-config", "/etc/media-monitor/stations.json"]
