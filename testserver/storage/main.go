// Storage puts Google's Cloud Storage emulator behind a proxy that misbehaves on purpose. It
// prints the address it chose. Usage: storage BACKEND
//
// Of each method, the first call and every second one after it fail. Reads are cut short after
// two messages, uploads are cut short or lose their reply in turn, and listings come two to a
// page. Objects whose names contain "corrupt", "wrongsum" or "stall" get that treatment instead.
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

const pageSize = 2

// raw passes messages through as they are.
type raw struct{}

func (raw) Marshal(v any) ([]byte, error)      { return *v.(*[]byte), nil }
func (raw) Unmarshal(data []byte, v any) error { *v.(*[]byte) = bytes.Clone(data); return nil }
func (raw) Name() string                       { return "proto" }

type proxy struct {
	backend *grpc.ClientConn
	mu      sync.Mutex
	calls   map[string]int
	stalled map[string]bool
}

// count returns how many calls of this method came before.
func (p *proxy) count(method string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := p.calls[method]
	p.calls[method]++
	return n
}

func (p *proxy) handle(_ any, in grpc.ServerStream) error {
	full, _ := grpc.MethodFromServerStream(in)
	method := full[strings.LastIndex(full, "/")+1:]
	ctx, cancel := context.WithCancel(in.Context())
	defer cancel()
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get("x-goog-request-params")) != 1 {
		return status.Error(codes.InvalidArgument, "no routing header")
	}
	out, err := p.backend.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, full)
	if err != nil {
		return err
	}
	switch method {
	case "WriteObject":
		return p.write(in, out)
	case "ReadObject":
		return p.read(in, out)
	}
	var request, reply []byte
	if err := in.RecvMsg(&request); err != nil {
		return err
	}
	if p.count(method)%2 == 0 {
		return status.Error(codes.Unavailable, "try again")
	}
	if err := out.SendMsg(&request); err != nil {
		return err
	}
	out.CloseSend()
	if err := out.RecvMsg(&reply); err != nil {
		return err
	}
	if method == "ListObjects" {
		reply = page(request, reply)
	}
	return in.SendMsg(&reply)
}

func (p *proxy) write(in grpc.ServerStream, out grpc.ClientStream) error {
	turn := p.count("WriteObject") % 3
	for sent := 0; ; sent++ {
		var m []byte
		err := in.RecvMsg(&m)
		if err != nil && err != io.EOF {
			return err
		}
		if turn == 0 && (sent == 1 || err == io.EOF) {
			return status.Error(codes.Unavailable, "cut short")
		}
		if err == io.EOF {
			break
		}
		if err := out.SendMsg(&m); err != nil {
			break // RecvMsg says why.
		}
	}
	out.CloseSend()
	var reply []byte
	if err := out.RecvMsg(&reply); err != nil {
		return err
	}
	if turn == 2 {
		return status.Error(codes.Unavailable, "the reply was lost")
	}
	return in.SendMsg(&reply)
}

func (p *proxy) read(in grpc.ServerStream, out grpc.ClientStream) error {
	var request []byte
	if err := in.RecvMsg(&request); err != nil {
		return err
	}
	if err := out.SendMsg(&request); err != nil {
		return err
	}
	out.CloseSend()
	for sent := 0; ; sent++ {
		var m []byte
		if err := out.RecvMsg(&m); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		name := string(field(request, 2))
		switch {
		case strings.Contains(name, "corrupt"):
			m[len(field(m, 1))/2] ^= 1
		case strings.Contains(name, "wrongsum"):
			// The last field of a kind wins: ObjectChecksums{crc32c: 1}.
			m = protowire.AppendBytes(protowire.AppendTag(m, 2, protowire.BytesType), []byte{0x0d, 1, 0, 0, 0})
		case strings.Contains(name, "stall"):
			p.mu.Lock()
			first := !p.stalled[name]
			p.stalled[name] = sent > 0 || !first
			p.mu.Unlock()
			if first && sent > 0 {
				<-in.Context().Done()
				return in.Context().Err()
			}
		default:
			if sent == 2 {
				return status.Error(codes.Unavailable, "cut short")
			}
		}
		if err := in.SendMsg(&m); err != nil {
			return err
		}
	}
}

// page cuts a ListObjectsResponse, which the emulator never does. Page tokens are offsets.
func page(request, reply []byte) []byte {
	from, _ := strconv.Atoi(string(field(request, 3)))
	var out []byte
	seen := 0
	for len(reply) > 0 {
		num, _, n := protowire.ConsumeField(reply)
		if n < 0 {
			log.Fatal(protowire.ParseError(n))
		}
		if num == 1 || num == 2 {
			if seen >= from && seen < from+pageSize {
				out = append(out, reply[:n]...)
			}
			seen++
		}
		reply = reply[n:]
	}
	if from+pageSize < seen {
		out = protowire.AppendString(protowire.AppendTag(out, 3, protowire.BytesType), strconv.Itoa(from+pageSize))
	}
	return out
}

// field returns the first field with this number, which must hold bytes, or nil.
func field(m []byte, want protowire.Number) []byte {
	for len(m) > 0 {
		num, typ, n := protowire.ConsumeTag(m)
		if n < 0 {
			return nil
		}
		m = m[n:]
		if num == want && typ == protowire.BytesType {
			v, _ := protowire.ConsumeBytes(m)
			return v
		}
		n = protowire.ConsumeFieldValue(num, typ, m)
		if n < 0 {
			return nil
		}
		m = m[n:]
	}
	return nil
}

func main() {
	const limit = 64 << 20
	conn, err := grpc.NewClient(os.Args[1],
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(raw{}), grpc.MaxCallRecvMsgSize(limit)))
	if err != nil {
		log.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	p := &proxy{backend: conn, calls: map[string]int{}, stalled: map[string]bool{}}
	s := grpc.NewServer(grpc.ForceServerCodec(raw{}), grpc.MaxRecvMsgSize(limit), grpc.UnknownServiceHandler(p.handle))
	fmt.Println(l.Addr())
	log.Fatal(s.Serve(l))
}
