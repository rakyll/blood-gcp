// Runs Google's in-memory Bigtable emulator on a free port and prints its address. With -flaky
// it fails the way a busy server does, so that clients have to resume and retry.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"sync"

	btpb "cloud.google.com/go/bigtable/apiv2/bigtablepb"
	"cloud.google.com/go/bigtable/bttest"
	rpcpb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// flakyStream cuts reads off in the middle of their fourth row, and reports half of each bulk
// write as failed the first time.
type flakyStream struct {
	grpc.ServerStream
	failWrites bool
}

func (s flakyStream) SendMsg(m any) error {
	switch m := m.(type) {
	case *btpb.ReadRowsResponse:
		rows := 0
		for i, c := range m.Chunks {
			if rows == 3 {
				c.RowStatus = nil // the row's end never arrives
				m.Chunks = m.Chunks[:i+1]
				if err := s.ServerStream.SendMsg(m); err != nil {
					return err
				}
				return status.Error(codes.Unavailable, "cut off")
			}
			if c.GetCommitRow() {
				rows++
			}
		}
	case *btpb.MutateRowsResponse:
		if s.failWrites {
			for _, e := range m.Entries {
				if e.Index%2 == 1 {
					e.Status = &rpcpb.Status{Code: int32(codes.Unavailable), Message: "try again"}
				}
			}
		}
	}
	return s.ServerStream.SendMsg(m)
}

func main() {
	flaky := flag.Bool("flaky", false, "fail often, but only in ways a client can recover from")
	flag.Parse()

	opts := []grpc.ServerOption{grpc.MaxRecvMsgSize(64 << 20)}
	if *flaky {
		var mu sync.Mutex
		calls := map[string]int{}
		odd := func(method string) bool {
			mu.Lock()
			defer mu.Unlock()
			calls[method]++
			return calls[method]%2 == 1
		}
		opts = append(opts,
			grpc.StreamInterceptor(func(srv any, s grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
				return h(srv, flakyStream{s, odd(info.FullMethod)})
			}),
			grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
				if strings.HasSuffix(info.FullMethod, "/MutateRow") && odd(info.FullMethod) {
					return nil, status.Error(codes.Unavailable, "try again")
				}
				return h(ctx, req)
			}))
	}
	srv, err := bttest.NewServer("127.0.0.1:0", opts...)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(srv.Addr)
	select {}
}
