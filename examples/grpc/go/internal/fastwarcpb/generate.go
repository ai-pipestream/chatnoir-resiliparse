// Package fastwarcpb holds the Go code generated from fastwarc-grpc's proto
// files. Regenerate it with "go generate ./..." (needs protoc, protoc-gen-go
// and protoc-gen-go-grpc on the PATH).
//
// The proto files don't set a go_package option, so we tell protoc-gen-go
// which Go package each file belongs to with the M flags below.
package fastwarcpb

//go:generate protoc -I ../../../../../fastwarc-grpc/proto --go_out=../.. --go_opt=module=example.com/warc-cdxj --go_opt=Mfastwarc/v1/warc.proto=example.com/warc-cdxj/internal/fastwarcpb --go_opt=Mfastwarc/v1/warc_service.proto=example.com/warc-cdxj/internal/fastwarcpb --go-grpc_out=../.. --go-grpc_opt=module=example.com/warc-cdxj --go-grpc_opt=Mfastwarc/v1/warc.proto=example.com/warc-cdxj/internal/fastwarcpb --go-grpc_opt=Mfastwarc/v1/warc_service.proto=example.com/warc-cdxj/internal/fastwarcpb fastwarc/v1/warc.proto fastwarc/v1/warc_service.proto
