// warc-cdxj builds a CDXJ index for a WARC file with the help of a
// fastwarc-grpc server.
//
//	warc-cdxj [-server host:port] [-timeout 30m] FILE > FILE.cdxj
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "example.com/warc-cdxj/internal/fastwarcpb"
)

func main() {
	server := flag.String("server", envOr("FASTWARC_SERVER", "localhost:50061"), "fastwarc-grpc address")
	timeout := flag.Duration("timeout", 30*time.Minute, "give up after this long")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: warc-cdxj [-server host:port] [-timeout 30m] FILE")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*server, *timeout, flag.Arg(0)); err != nil {
		fmt.Fprintln(os.Stderr, "warc-cdxj:", err)
		os.Exit(1)
	}
}

// [start-run]
func run(server string, timeout time.Duration, path string) error {
	// NewClient doesn't connect yet; the first call does. Plaintext,
	// because the server doesn't do TLS.
	conn, err := grpc.NewClient(server,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// A batch of events can be larger than gRPC-Go's 4 MiB default.
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20)),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	entries, err := Index(ctx, pb.NewWarcServiceClient(conn), file)
	if err != nil {
		return err
	}

	out := bufio.NewWriter(os.Stdout)
	if err := WriteCDXJ(out, filepath.Base(path), entries); err != nil {
		return err
	}
	return out.Flush()
}

// [end-run]

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
