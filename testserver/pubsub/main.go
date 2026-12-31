// Pubsub runs Google's in-memory Pub/Sub server and prints its address. With -flaky it fails the
// way a busy server does: every other publish, acknowledgement and deadline change is refused at
// first, and streams break off after three responses.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// flakyStream breaks off instead of sending its fourth response, which is lost.
type flakyStream struct {
	grpc.ServerStream
	sent int
}

func (s *flakyStream) SendMsg(m any) error {
	s.sent++
	if s.sent == 4 {
		return status.Error(codes.Unavailable, "cut off")
	}
	return s.ServerStream.SendMsg(m)
}

func main() {
	flaky := flag.Bool("flaky", false, "fail often, but only in ways a client can recover from")
	flag.Parse()
	if !*flaky {
		fmt.Println(pstest.NewServer().Addr)
		select {}
	}

	backend, err := grpc.NewClient(pstest.NewServer().Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	p := &proxy{pub: pubsubpb.NewPublisherClient(backend), sub: pubsubpb.NewSubscriberClient(backend)}
	var mu sync.Mutex
	calls := map[string]int{}
	srv := grpc.NewServer(
		grpc.StreamInterceptor(func(srv any, s grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return h(srv, &flakyStream{ServerStream: s})
		}),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
			if method == "Publish" || method == "Acknowledge" || method == "ModifyAckDeadline" {
				mu.Lock()
				calls[method]++
				n := calls[method]
				mu.Unlock()
				if n%4 == 1 {
					return nil, status.Error(codes.Unavailable, "try again")
				} else if n%4 == 3 {
					return nil, status.Error(codes.Aborted, "try again")
				}
			}
			md, _ := metadata.FromIncomingContext(ctx)
			if len(md.Get("x-goog-request-params")) != 1 {
				return nil, status.Error(codes.InvalidArgument, "no routing header")
			}
			return h(ctx, req)
		}))
	pubsubpb.RegisterPublisherServer(srv, p)
	pubsubpb.RegisterSubscriberServer(srv, p)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(lis.Addr())
	log.Fatal(srv.Serve(lis))
}
