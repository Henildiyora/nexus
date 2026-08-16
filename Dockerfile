# Build
FROM golang:1.26-alpine AS builder

WORKDIR /app

# Copy dependency files first and download deps — this is a caching
# optimization: Docker only re-runs `go mod download` if go.mod/go.sum
# actually changed, not on every single code edit.
COPY go.mod go.sum ./
RUN go mod download

# Now copy the rest of the source and build
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /statestore ./cmd/statestore

# Run
# Alpine is a minimal Linux distro — final image is tens of MB, not GBs,
# since it doesn't carry the Go compiler/toolchain at all.
FROM alpine:latest

WORKDIR /root/

COPY --from=builder /statestore .

EXPOSE 50051 2112

CMD ["./statestore"]