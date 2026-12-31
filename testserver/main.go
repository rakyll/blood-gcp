// A gRPC server that behaves and misbehaves on request, for testing connections against Google's
// own Go implementation. Requests and replies are raw bytes; no .proto files are involved.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error)      { return *v.(*[]byte), nil }
func (rawCodec) Unmarshal(data []byte, v any) error { *v.(*[]byte) = bytes.Clone(data); return nil }
func (rawCodec) Name() string                       { return "raw" }

// listener remembers its connections so that a call can cut them all.
type listener struct {
	net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func (l *listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.mu.Lock()
		l.conns = append(l.conns, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *listener) cutAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.Close()
	}
	l.conns = nil
}

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "address to listen on")
	maxAge := flag.Duration("max-age", 0, "say goodbye to connections older than this")
	flag.Parse()

	inner, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	lis := &listener{Listener: inner}

	var mu sync.Mutex
	failures := map[string]int{}

	handle := func(_ any, s grpc.ServerStream) error {
		path, _ := grpc.MethodFromServerStream(s)
		method := path[strings.LastIndex(path, "/")+1:]
		reply := func(b []byte) error { return s.SendMsg(&b) }
		var req []byte
		if method != "Chat" {
			if err := s.RecvMsg(&req); err != nil {
				return err
			}
		}
		switch method {
		case "Echo":
			return reply(req)
		case "Headers": // one "name=value" line per request header asked for
			md, _ := metadata.FromIncomingContext(s.Context())
			var out strings.Builder
			for _, name := range strings.Fields(string(req)) {
				fmt.Fprintf(&out, "%s=%s\n", name, strings.Join(md.Get(name), ","))
			}
			return reply([]byte(out.String()))
		case "Peer": // the address this connection comes from, which tells connections apart
			p, _ := peer.FromContext(s.Context())
			return reply([]byte(p.Addr.String()))
		case "Many": // "count size [status]": count messages of size bytes, each filled with its number
			var count, size, code int
			fmt.Sscan(string(req), &count, &size, &code)
			for i := range count {
				if err := reply(bytes.Repeat([]byte{byte(i)}, size)); err != nil {
					return err
				}
			}
			return status.Error(codes.Code(code), "after the messages")
		case "Fail": // "code message"
			code, msg, _ := strings.Cut(string(req), " ")
			n, _ := strconv.Atoi(code)
			return status.Error(codes.Code(n), msg)
		case "Flaky": // "name n": unavailable the first n times
			var name string
			var n int
			fmt.Sscan(string(req), &name, &n)
			mu.Lock()
			failures[name]++
			seen := failures[name]
			mu.Unlock()
			if seen <= n {
				return status.Error(codes.Unavailable, "try again")
			}
			return reply([]byte(strconv.Itoa(seen)))
		case "Sleep": // milliseconds
			ms, _ := strconv.Atoi(string(req))
			select {
			case <-time.After(time.Duration(ms) * time.Millisecond):
				return reply([]byte("awake"))
			case <-s.Context().Done():
				return s.Context().Err()
			}
		case "Cut": // drops every connection without a word
			lis.cutAll()
			return nil
		case "Chat": // echoes each message; "bye" ends the call early
			for {
				var in []byte
				if err := s.RecvMsg(&in); err == io.EOF {
					return nil
				} else if err != nil {
					return err
				}
				if string(in) == "bye" {
					return status.Error(codes.Aborted, "bye")
				}
				if err := reply(in); err != nil {
					return err
				}
			}
		}
		return status.Error(codes.Unimplemented, method)
	}

	srv := grpc.NewServer(
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(handle),
		grpc.MaxRecvMsgSize(64<<20),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionAge: *maxAge}),
	)
	fmt.Println(inner.Addr())
	log.Fatal(srv.Serve(lis))
}
