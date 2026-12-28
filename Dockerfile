# Build stage: pinned Go version matching go.mod
FROM golang:1.26.3-alpine AS builder

WORKDIR /app

# Copy dependency files first so Docker caches `go mod download`
# until go.mod or go.sum actually changes.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /statestore ./cmd/statestore

# Runtime stage: minimal pinned Alpine image (no Go toolchain)
FROM alpine:3.25.1

WORKDIR /root/

COPY --from=builder /statestore .

EXPOSE 50051 2112

CMD ["./statestore"]
