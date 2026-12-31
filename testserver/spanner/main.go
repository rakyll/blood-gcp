// Spanner puts Google's Spanner emulator behind a proxy that misbehaves on purpose. It prints
// the address it chose. Usage: spanner BACKEND
// First it creates the instance the tests use in the emulator.
//
// Results come one part of a value at a time, and break off every five messages, to be resumed.
// Of each method, the first call and every second one after it are carried out but lose their
// reply. Now and then it claims to have forgotten the session. Commits are in turn aborted, answered with a request to confirm, and let through.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
)

type server struct {
	spannerpb.UnimplementedSpannerServer
	backend spannerpb.SpannerClient
	mu      sync.Mutex
	calls   map[string]int
	// Commits waiting to be confirmed, by transaction.
	waiting map[string]*spannerpb.CommitRequest
}

func (s *server) count(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.calls[method]
	s.calls[method]++
	return n
}

// lose drops every other reply.
func lose[T any](s *server, method string, reply T, err error) (T, error) {
	if err == nil && s.count(method)%2 == 0 {
		var none T
		return none, status.Error(codes.Unavailable, "the reply was lost")
	}
	return reply, err
}

// forget claims, every so often, that the session is gone.
func (s *server) forget(method string, every int, session string) error {
	if s.count("forget "+method)%every == every-1 {
		return status.Error(codes.NotFound, "Session not found: "+session)
	}
	return nil
}

func outgoing(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	out := metadata.MD{}
	for _, k := range []string{"x-goog-request-params", "google-cloud-resource-prefix", "x-goog-spanner-route-to-leader"} {
		out.Append(k, md.Get(k)...)
	}
	return metadata.NewOutgoingContext(ctx, out)
}

func (s *server) CreateSession(ctx context.Context, r *spannerpb.CreateSessionRequest) (*spannerpb.Session, error) {
	reply, err := s.backend.CreateSession(outgoing(ctx), r)
	return lose(s, "CreateSession", reply, err)
}

func (s *server) BeginTransaction(ctx context.Context, r *spannerpb.BeginTransactionRequest) (*spannerpb.Transaction, error) {
	if err := s.forget("BeginTransaction", 5, r.Session); err != nil {
		return nil, err
	}
	if s.count("BeginTransaction")%2 == 0 {
		return nil, status.Error(codes.Unavailable, "try again") // The emulator allows only one at a time.
	}
	return s.backend.BeginTransaction(outgoing(ctx), r)
}

func (s *server) ExecuteSql(ctx context.Context, r *spannerpb.ExecuteSqlRequest) (*spannerpb.ResultSet, error) {
	reply, err := s.backend.ExecuteSql(outgoing(ctx), r)
	return lose(s, "ExecuteSql", reply, err)
}

func (s *server) ExecuteBatchDml(ctx context.Context, r *spannerpb.ExecuteBatchDmlRequest) (*spannerpb.ExecuteBatchDmlResponse, error) {
	reply, err := s.backend.ExecuteBatchDml(outgoing(ctx), r)
	return lose(s, "ExecuteBatchDml", reply, err)
}

func (s *server) Rollback(ctx context.Context, r *spannerpb.RollbackRequest) (*emptypb.Empty, error) {
	return s.backend.Rollback(outgoing(ctx), r)
}

// commit adds the statistics the emulator leaves out.
func (s *server) commit(ctx context.Context, r *spannerpb.CommitRequest) (*spannerpb.CommitResponse, error) {
	reply, err := s.backend.Commit(outgoing(ctx), r)
	if err == nil && r.ReturnCommitStats {
		reply.CommitStats = &spannerpb.CommitResponse_CommitStats{MutationCount: 42}
	}
	return reply, err
}

func (s *server) Commit(ctx context.Context, r *spannerpb.CommitRequest) (*spannerpb.CommitResponse, error) {
	id := string(r.GetTransactionId())
	s.mu.Lock()
	first := s.waiting[id]
	delete(s.waiting, id)
	s.mu.Unlock()
	if first != nil {
		if t := r.PrecommitToken; t == nil || string(t.PrecommitToken) != "confirm" || len(r.Mutations) > 0 {
			return nil, status.Errorf(codes.InvalidArgument, "not a confirmation: %v", r)
		}
		return s.commit(ctx, first)
	}
	switch s.count("Commit") % 3 {
	case 0:
		s.backend.Rollback(outgoing(ctx), &spannerpb.RollbackRequest{Session: r.Session, TransactionId: r.GetTransactionId()})
		return nil, status.Error(codes.Aborted, "aborted by the test")
	case 1:
		s.mu.Lock()
		s.waiting[id] = r
		s.mu.Unlock()
		token := &spannerpb.MultiplexedSessionPrecommitToken{PrecommitToken: []byte("confirm"), SeqNum: 1 << 30}
		return &spannerpb.CommitResponse{MultiplexedSessionRetry: &spannerpb.CommitResponse_PrecommitToken{PrecommitToken: token}}, nil
	}
	return s.commit(ctx, r)
}

func (s *server) StreamingRead(r *spannerpb.ReadRequest, to spannerpb.Spanner_StreamingReadServer) error {
	if r.Transaction.GetSingleUse() != nil && r.ResumeToken == nil {
		if err := s.forget("StreamingRead", 4, r.Session); err != nil {
			return err
		}
	}
	token := r.ResumeToken
	r.ResumeToken = nil
	from, err := s.backend.StreamingRead(outgoing(to.Context()), r)
	if err != nil {
		return err
	}
	return relay(token, from, to)
}

func (s *server) ExecuteStreamingSql(r *spannerpb.ExecuteSqlRequest, to spannerpb.Spanner_ExecuteStreamingSqlServer) error {
	if r.Transaction.GetSingleUse() != nil && r.ResumeToken == nil {
		if err := s.forget("ExecuteStreamingSql", 4, r.Session); err != nil {
			return err
		}
	}
	token := r.ResumeToken
	r.ResumeToken = nil
	from, err := s.backend.ExecuteStreamingSql(outgoing(to.Context()), r)
	if err != nil {
		return err
	}
	return relay(token, from, to)
}

// relay cuts the results into small messages, of which every third can be resumed after. A
// resume token is the number of messages before it.
func relay(token []byte, from interface {
	Recv() (*spannerpb.PartialResultSet, error)
}, to interface {
	Send(*spannerpb.PartialResultSet) error
}) error {
	var all []*spannerpb.PartialResultSet
	for {
		m, err := from.Recv()
		if err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		if m.ChunkedValue {
			log.Fatal("the emulator split a value, which this proxy does not expect")
		}
		values := m.Values
		m.Values, m.ResumeToken, m.Last = nil, nil, false
		all = append(all, m)
		for _, v := range values {
			if a, b := split(v); a != nil {
				all = append(all, &spannerpb.PartialResultSet{Values: []*structpb.Value{a}, ChunkedValue: true})
				v = b
			}
			all = append(all, &spannerpb.PartialResultSet{Values: []*structpb.Value{v}})
		}
	}
	at, _ := strconv.Atoi(string(token))
	for sent := 0; at < len(all); sent++ {
		if sent == 5 {
			return status.Error(codes.Unavailable, "cut short")
		}
		m := all[at]
		at++
		if at%3 == 0 {
			m.ResumeToken = []byte(strconv.Itoa(at))
		}
		if err := to.Send(m); err != nil {
			return err
		}
	}
	return nil
}

// split cuts a value in two, or returns nil if that is not allowed.
func split(v *structpb.Value) (a, b *structpb.Value) {
	switch k := v.Kind.(type) {
	case *structpb.Value_StringValue:
		at := len(k.StringValue) / 2
		for at > 0 && !utf8.RuneStart(k.StringValue[at]) {
			at--
		}
		if at == 0 {
			return nil, nil
		}
		return structpb.NewStringValue(k.StringValue[:at]), structpb.NewStringValue(k.StringValue[at:])
	case *structpb.Value_ListValue:
		all := k.ListValue.Values
		if len(all) == 0 {
			return nil, nil
		}
		mid := len(all) / 2
		x, y := split(all[mid])
		if x == nil {
			return nil, nil
		}
		return structpb.NewListValue(&structpb.ListValue{Values: append(append([]*structpb.Value{}, all[:mid]...), x)}),
			structpb.NewListValue(&structpb.ListValue{Values: append([]*structpb.Value{y}, all[mid+1:]...)})
	}
	return nil, nil
}

// createInstance waits for the emulator and makes the instance the tests use.
func createInstance(conn *grpc.ClientConn) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := instancepb.NewInstanceAdminClient(conn).CreateInstance(ctx, &instancepb.CreateInstanceRequest{
		Parent:     "projects/p",
		InstanceId: "blood",
		Instance:   &instancepb.Instance{Config: "projects/p/instanceConfigs/emulator-config", DisplayName: "blood", NodeCount: 1},
	}, grpc.WaitForReady(true))
	if err != nil && status.Code(err) != codes.AlreadyExists {
		log.Fatal("Google's Spanner emulator: ", err)
	}
}

func main() {
	conn, err := grpc.NewClient(os.Args[1], grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	if err != nil {
		log.Fatal(err)
	}
	createInstance(conn)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	s := grpc.NewServer()
	spannerpb.RegisterSpannerServer(s, &server{backend: spannerpb.NewSpannerClient(conn), calls: map[string]int{}, waiting: map[string]*spannerpb.CommitRequest{}})
	fmt.Println(l.Addr())
	log.Fatal(s.Serve(l))
}
