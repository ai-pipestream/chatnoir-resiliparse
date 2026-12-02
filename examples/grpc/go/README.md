# warc-cdxj (Go)

Builds a sorted CDXJ index for a WARC file with the help of fastwarc-grpc. The step-by-step explanation is in the
Resiliparse manual, `docs/man/grpc/go.rst`.

```sh
# 1. start the server (repository root)
cargo build --release -p fastwarc-grpc && ./target/release/fastwarc-grpc

# 2. build and run (this directory)
go build -o warc-cdxj .
./warc-cdxj ../../../test-data/warcfile.warc.gz > warcfile.cdxj
```

`go test ./...` runs the end-to-end tests against the server. Set `FASTWARC_SERVER=host:port` if it isn't on
`localhost:50061`.

The generated gRPC code in `internal/fastwarcpb` is checked in, so building needs only Go (1.26, which the `go`
command downloads by itself if yours is older). To regenerate it after a proto change, install `protoc`,
`protoc-gen-go` and `protoc-gen-go-grpc` and run `go generate ./...`.
