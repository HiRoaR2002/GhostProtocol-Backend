# Build Stage
FROM golang:1.22-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# Build static binary
RUN CGO_ENABLED=0 GOOS=linux go build -o ghostprotocol .

# Final Stage
FROM alpine:latest

WORKDIR /root/

COPY --from=builder /app/ghostprotocol .

# Expose HTTP/WS Port
EXPOSE 3000

# Expose WebRTC UDP Port Range (Must equal what you configure in env vars)
# We'll document 50000-50100 for this example
EXPOSE 50000-50100/udp

# Run
CMD ["./ghostprotocol"]
