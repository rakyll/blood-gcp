// Logging imitates Google's Cloud Logging, which has no emulator, and prints its address. It
// checks that entries say everything Google wants, and drops those it gets twice. Every other
// write is carried out but loses its reply, and every other read fails for a moment. Lists come
// at most three hundred at a time, after an empty page. Entries whose text is "bad" are refused, and
// those around them kept. Of the query language it knows only the parts the tests use.
package main

import (
	"context"
	"fmt"
	"log"
	"maps"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "cloud.google.com/go/logging/apiv2/loggingpb"
	"google.golang.org/genproto/googleapis/api/label"
	"google.golang.org/genproto/googleapis/api/metric"
	ltype "google.golang.org/genproto/googleapis/logging/type"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type server struct {
	pb.UnimplementedLoggingServiceV2Server
	pb.UnimplementedConfigServiceV2Server
	pb.UnimplementedMetricsServiceV2Server
	mu      sync.Mutex
	entries []*pb.LogEntry
	seen    map[string]bool
	calls   map[string]int
	sinks   map[string]*pb.LogSink   // by full name
	metrics map[string]*pb.LogMetric // by full name
}

var logName = regexp.MustCompile(`^projects/[a-z-]+/logs/[A-Za-z0-9_.%-]+$`)

func (s *server) WriteLogEntries(_ context.Context, r *pb.WriteLogEntriesRequest) (*pb.WriteLogEntriesResponse, error) {
	if !r.PartialSuccess || len(r.Entries) == 0 || len(r.Entries) > 1000 {
		return nil, status.Error(codes.InvalidArgument, "bad request")
	}
	refused := 0
	for _, e := range r.Entries {
		if !logName.MatchString(e.LogName) || e.Resource.GetType() == "" || e.InsertId == "" || e.Timestamp == nil || e.Payload == nil || e.ReceiveTimestamp != nil {
			return nil, status.Errorf(codes.InvalidArgument, "incomplete entry: %v", e)
		}
		if e.GetTextPayload() == "bad" {
			refused++
			continue
		}
		key := e.LogName + e.InsertId + e.Timestamp.AsTime().String()
		if !s.seen[key] {
			s.seen[key] = true
			e.ReceiveTimestamp = timestamppb.Now()
			s.entries = append(s.entries, e)
		}
	}
	if refused > 0 {
		return nil, status.Errorf(codes.InvalidArgument, "%d entries were refused", refused)
	}
	if s.calls["WriteLogEntries"]%2 == 1 {
		return nil, status.Error(codes.Unavailable, "the reply was lost")
	}
	return &pb.WriteLogEntriesResponse{}, nil
}

var (
	since = regexp.MustCompile(`timestamp ?>= ?"([^"]+)"`)
	named = regexp.MustCompile(`logName="([^"]+)"`)
	level = regexp.MustCompile(`severity>=([A-Z]+)`)
)

func (s *server) ListLogEntries(_ context.Context, r *pb.ListLogEntriesRequest) (*pb.ListLogEntriesResponse, error) {
	from := since.FindStringSubmatch(r.Filter)
	if from == nil || len(r.ResourceNames) != 1 || r.PageSize < 1 || r.PageSize > 1000 {
		return nil, status.Error(codes.InvalidArgument, "bad request")
	}
	start, err := time.Parse(time.RFC3339, from[1])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	name, least := named.FindStringSubmatch(r.Filter), level.FindStringSubmatch(r.Filter)
	var found []*pb.LogEntry
	for _, e := range s.entries {
		if strings.HasPrefix(e.LogName, r.ResourceNames[0]+"/logs/") && !e.Timestamp.AsTime().Before(start) &&
			(name == nil || name[1] == e.LogName) && (least == nil || int32(e.Severity) >= ltype.LogSeverity_value[least[1]]) {
			found = append(found, e)
		}
	}
	slices.SortStableFunc(found, func(a, b *pb.LogEntry) int {
		if c := a.Timestamp.AsTime().Compare(b.Timestamp.AsTime()); c != 0 {
			return c
		}
		return strings.Compare(a.InsertId, b.InsertId)
	})
	switch r.OrderBy {
	case "timestamp asc":
	case "timestamp desc":
		slices.Reverse(found)
	default:
		return nil, status.Error(codes.InvalidArgument, "bad order")
	}
	if r.PageToken == "" {
		return &pb.ListLogEntriesResponse{NextPageToken: "0"}, nil
	}
	some, next := page(found, r.PageToken, min(int(r.PageSize), 300))
	return &pb.ListLogEntriesResponse{Entries: some, NextPageToken: next}, nil
}

// page returns some of the items from token on, and the token of the next page.
func page[T any](items []T, token string, size int) ([]T, string) {
	from, _ := strconv.Atoi(token)
	to := min(from+size, len(items))
	if to == len(items) {
		return items[from:], ""
	}
	return items[from:to], strconv.Itoa(to)
}

func (s *server) ListLogs(_ context.Context, r *pb.ListLogsRequest) (*pb.ListLogsResponse, error) {
	var names []string
	for _, e := range s.entries {
		if strings.HasPrefix(e.LogName, r.Parent+"/logs/") {
			names = append(names, e.LogName)
		}
	}
	slices.Sort(names)
	some, next := page(slices.Compact(names), r.PageToken, 3)
	return &pb.ListLogsResponse{LogNames: some, NextPageToken: next}, nil
}

func (s *server) DeleteLog(_ context.Context, r *pb.DeleteLogRequest) (*emptypb.Empty, error) {
	before := len(s.entries)
	s.entries = slices.DeleteFunc(s.entries, func(e *pb.LogEntry) bool { return e.LogName == r.LogName })
	if len(s.entries) == before {
		return nil, status.Errorf(codes.NotFound, "Log [%s] does not exist.", r.LogName)
	}
	return &emptypb.Empty{}, nil
}

// under returns what belongs to the project, sorted by name.
func under[T any](all map[string]T, parent string) []T {
	var out []T
	for _, name := range slices.Sorted(maps.Keys(all)) {
		if strings.HasPrefix(name, parent+"/") {
			out = append(out, all[name])
		}
	}
	return out
}

func missing(name string) error { return status.Errorf(codes.NotFound, "%s does not exist", name) }

func (s *server) CreateSink(_ context.Context, r *pb.CreateSinkRequest) (*pb.LogSink, error) {
	name := r.Parent + "/sinks/" + r.Sink.GetName()
	if s.sinks[name] != nil {
		return nil, status.Errorf(codes.AlreadyExists, "%s already exists", name)
	}
	if !r.UniqueWriterIdentity || !strings.Contains(r.Sink.Destination, ".googleapis.com/") {
		return nil, status.Error(codes.InvalidArgument, "bad sink")
	}
	out := proto.CloneOf(r.Sink)
	out.WriterIdentity = "serviceAccount:service-1@gcp-sa-logging.iam.gserviceaccount.com"
	out.CreateTime, out.UpdateTime = timestamppb.Now(), timestamppb.Now()
	s.sinks[name] = out
	return out, nil
}

func (s *server) GetSink(_ context.Context, r *pb.GetSinkRequest) (*pb.LogSink, error) {
	if x := s.sinks[r.SinkName]; x != nil {
		return x, nil
	}
	return nil, missing(r.SinkName)
}

func (s *server) UpdateSink(_ context.Context, r *pb.UpdateSinkRequest) (*pb.LogSink, error) {
	x := s.sinks[r.SinkName]
	if x == nil {
		return nil, missing(r.SinkName)
	}
	if !r.UniqueWriterIdentity || len(r.UpdateMask.GetPaths()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "bad update")
	}
	out := proto.CloneOf(x)
	for _, p := range r.UpdateMask.Paths {
		f := out.ProtoReflect().Descriptor().Fields().ByName(protoreflect.Name(p))
		if f == nil {
			return nil, status.Errorf(codes.InvalidArgument, "cannot update %q", p)
		}
		if from := r.Sink.ProtoReflect(); from.Has(f) {
			out.ProtoReflect().Set(f, from.Get(f))
		} else {
			out.ProtoReflect().Clear(f)
		}
	}
	out.UpdateTime = timestamppb.Now()
	s.sinks[r.SinkName] = out
	return out, nil
}

func (s *server) DeleteSink(_ context.Context, r *pb.DeleteSinkRequest) (*emptypb.Empty, error) {
	if s.sinks[r.SinkName] == nil {
		return nil, missing(r.SinkName)
	}
	delete(s.sinks, r.SinkName)
	return &emptypb.Empty{}, nil
}

func (s *server) ListSinks(_ context.Context, r *pb.ListSinksRequest) (*pb.ListSinksResponse, error) {
	some, next := page(under(s.sinks, r.Parent), r.PageToken, 2)
	return &pb.ListSinksResponse{Sinks: some, NextPageToken: next}, nil
}

func metricPath(parent, id string) string {
	return parent + "/metrics/" + strings.ReplaceAll(id, "/", "%2F")
}

func (s *server) CreateLogMetric(_ context.Context, r *pb.CreateLogMetricRequest) (*pb.LogMetric, error) {
	name := metricPath(r.Parent, r.Metric.GetName())
	if s.metrics[name] != nil {
		return nil, status.Errorf(codes.AlreadyExists, "%s already exists", name)
	}
	if r.Metric.Filter == "" {
		return nil, status.Error(codes.InvalidArgument, "no filter")
	}
	out := proto.CloneOf(r.Metric)
	out.CreateTime, out.UpdateTime = timestamppb.Now(), timestamppb.Now()
	// Google fills this in; an update that leaves it out would lose it.
	out.MetricDescriptor = &metric.MetricDescriptor{
		MetricKind: metric.MetricDescriptor_DELTA, ValueType: metric.MetricDescriptor_INT64, Unit: "1",
		Labels: []*label.LabelDescriptor{{Key: "user", ValueType: label.LabelDescriptor_STRING}},
	}
	out.LabelExtractors = map[string]string{"user": "EXTRACT(jsonPayload.user)"}
	s.metrics[name] = out
	return out, nil
}

func (s *server) GetLogMetric(_ context.Context, r *pb.GetLogMetricRequest) (*pb.LogMetric, error) {
	if x := s.metrics[r.MetricName]; x != nil {
		return x, nil
	}
	return nil, missing(r.MetricName)
}

func (s *server) UpdateLogMetric(_ context.Context, r *pb.UpdateLogMetricRequest) (*pb.LogMetric, error) {
	x := s.metrics[r.MetricName]
	if x == nil {
		return nil, missing(r.MetricName)
	}
	if !proto.Equal(x.MetricDescriptor, r.Metric.MetricDescriptor) || len(r.Metric.LabelExtractors) != len(x.LabelExtractors) {
		return nil, status.Error(codes.InvalidArgument, "the update would lose the metric's labels")
	}
	out := proto.CloneOf(r.Metric)
	out.CreateTime, out.UpdateTime = x.CreateTime, timestamppb.Now()
	s.metrics[r.MetricName] = out
	return out, nil
}

func (s *server) DeleteLogMetric(_ context.Context, r *pb.DeleteLogMetricRequest) (*emptypb.Empty, error) {
	if s.metrics[r.MetricName] == nil {
		return nil, missing(r.MetricName)
	}
	delete(s.metrics, r.MetricName)
	return &emptypb.Empty{}, nil
}

func (s *server) ListLogMetrics(_ context.Context, r *pb.ListLogMetricsRequest) (*pb.ListLogMetricsResponse, error) {
	some, next := page(under(s.metrics, r.Parent), r.PageToken, 2)
	return &pb.ListLogMetricsResponse{Metrics: some, NextPageToken: next}, nil
}

func main() {
	s := &server{seen: map[string]bool{}, calls: map[string]int{}, sinks: map[string]*pb.LogSink{}, metrics: map[string]*pb.LogMetric{}}
	guard := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
		s.calls[method]++
		md, _ := metadata.FromIncomingContext(ctx)
		if p := md.Get("x-goog-request-params"); method != "WriteLogEntries" && method != "ListLogEntries" && (len(p) != 1 || !strings.Contains(p[0], "=projects%2F")) {
			return nil, status.Errorf(codes.InvalidArgument, "bad routing header %q", p)
		}
		if strings.HasPrefix(method, "List") || strings.HasPrefix(method, "Get") {
			switch s.calls[method] % 4 {
			case 1:
				return nil, status.Error(codes.Unavailable, "try again")
			case 3:
				return nil, status.Error(codes.ResourceExhausted, "too many requests")
			}
		}
		return h(ctx, req)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(guard))
	pb.RegisterLoggingServiceV2Server(srv, s)
	pb.RegisterConfigServiceV2Server(srv, s)
	pb.RegisterMetricsServiceV2Server(srv, s)
	fmt.Println(lis.Addr())
	log.Fatal(srv.Serve(lis))
}
