// Memorystore imitates Google's Memorystore for Valkey, which has no emulator, and prints its
// address.
//
// It checks what Google documents, such as names, networks and what can be changed. A change finishes
// the second time its operation is asked for. Lists come two entries at a time. Every other read
// fails for a moment, and the first change of each kind loses its reply, so that it is only made once
// if its request ID is the same when it comes again. Creating an instance called "doomed" fails. The
// location "us-lost1" never answers.
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	pb "cloud.google.com/go/memorystore/apiv1/memorystorepb"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type operation struct {
	pb     *longrunningpb.Operation
	asked  int
	finish func() *spb.Status
}

type server struct {
	pb.UnimplementedMemorystoreServer
	longrunningpb.UnimplementedOperationsServer
	mu          sync.Mutex
	instances   map[string]*pb.Instance
	collections map[string]*pb.BackupCollection
	backups     map[string]*pb.Backup
	ops         map[string]*operation
	requests    map[string]*longrunningpb.Operation
	lost        map[string]bool
	counter     int
	reads       int
}

var (
	id       = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{2,61}[a-z0-9]$`)
	parent   = regexp.MustCompile(`^projects/p/locations/[a-z]+-[a-z]+[0-9]$`)
	uuid4    = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	made     = timestamppb.New(time.Date(2024, 1, 2, 3, 4, 5, 678000000, time.UTC))
	versions = []string{"VALKEY_7_2", "VALKEY_8_0", "VALKEY_9_0"}
)

func bad(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}

func (s *server) next() string {
	s.counter++
	return fmt.Sprintf("%08x", s.counter)
}

// start begins a change of the thing called name. A request that comes again changes nothing.
func (s *server) start(kind, requestID, name string, check func() error, begin func() func() *spb.Status) (*longrunningpb.Operation, error) {
	if requestID != "" {
		if !uuid4.MatchString(requestID) {
			return nil, bad("bad request ID %q", requestID)
		}
		if op := s.requests[requestID]; op != nil {
			return op, nil
		}
	}
	if err := check(); err != nil {
		return nil, err
	}
	place, _, _ := strings.Cut(name, "/instances/")
	place, _, _ = strings.Cut(place, "/backupCollections/")
	op := &operation{pb: &longrunningpb.Operation{Name: place + "/operations/operation-" + s.next()}, finish: begin()}
	s.ops[op.pb.Name] = op
	if requestID != "" {
		s.requests[requestID] = proto.CloneOf(op.pb)
		if !s.lost[kind] {
			s.lost[kind] = true
			return nil, status.Error(codes.Unavailable, "the reply was lost")
		}
	}
	return op.pb, nil
}

func (s *server) GetOperation(_ context.Context, r *longrunningpb.GetOperationRequest) (*longrunningpb.Operation, error) {
	op := s.ops[r.Name]
	if op == nil {
		return nil, status.Errorf(codes.NotFound, "Operation %q not found.", r.Name)
	}
	if op.asked++; op.asked == 2 && !op.pb.Done {
		op.pb.Done = true
		if failed := op.finish(); failed != nil {
			op.pb.Result = &longrunningpb.Operation_Error{Error: failed}
		} else {
			value, _ := anypb.New(&emptypb.Empty{})
			op.pb.Result = &longrunningpb.Operation_Response{Response: value}
		}
	}
	return op.pb, nil
}

func (s *server) CancelOperation(_ context.Context, r *longrunningpb.CancelOperationRequest) (*emptypb.Empty, error) {
	op := s.ops[r.Name]
	if op == nil {
		return nil, status.Errorf(codes.NotFound, "Operation %q not found.", r.Name)
	}
	if !op.pb.Done {
		op.pb.Done = true
		op.pb.Result = &longrunningpb.Operation_Error{Error: &spb.Status{Code: int32(codes.Canceled), Message: "cancelled"}}
	}
	return &emptypb.Empty{}, nil
}

func (s *server) find(name string) (*pb.Instance, error) {
	if x := s.instances[name]; x != nil {
		return x, nil
	}
	return nil, status.Errorf(codes.NotFound, "Resource '%s' was not found", name)
}

func (s *server) ready(name string) (*pb.Instance, error) {
	x, err := s.find(name)
	if err == nil && x.State != pb.Instance_ACTIVE {
		err = status.Error(codes.FailedPrecondition, "The instance is not ready.")
	}
	return x, err
}

func checkInstance(x *pb.Instance) error {
	switch {
	case x.ShardCount < 1 || x.GetReplicaCount() < 0 || x.GetReplicaCount() > 5:
		return bad("bad number of nodes")
	case x.Mode == pb.Instance_CLUSTER_DISABLED && x.ShardCount != 1:
		return bad("only one shard without cluster mode")
	case !slices.Contains(versions, x.EngineVersion):
		return bad("bad engine version %q", x.EngineVersion)
	}
	if b := x.AutomatedBackupConfig; b != nil && b.AutomatedBackupMode == pb.AutomatedBackupConfig_ENABLED {
		at, keep := b.GetFixedFrequencySchedule().GetStartTime(), b.GetRetention().AsDuration()
		if at == nil || at.Minutes != 0 || keep < 24*time.Hour || keep > 365*24*time.Hour {
			return bad("bad automated backups")
		}
	}
	if p := x.PersistenceConfig; p != nil && (p.Mode == 0 || (p.Mode == pb.PersistenceConfig_RDB) != (p.RdbConfig != nil) || (p.Mode == pb.PersistenceConfig_AOF) != (p.AofConfig != nil)) {
		return bad("bad persistence")
	}
	if p := x.MaintenancePolicy; p != nil && (len(p.WeeklyMaintenanceWindow) != 1 || p.WeeklyMaintenanceWindow[0].Day == 0 || p.WeeklyMaintenanceWindow[0].StartTime == nil) {
		return bad("bad maintenance window")
	}
	return nil
}

func (s *server) CreateInstance(_ context.Context, r *pb.CreateInstanceRequest) (*longrunningpb.Operation, error) {
	name := r.Parent + "/instances/" + r.InstanceId
	x := proto.CloneOf(r.Instance)
	return s.start("create", r.RequestId, name, func() error {
		if !parent.MatchString(r.Parent) || !id.MatchString(r.InstanceId) {
			return bad("bad name %q", name)
		}
		if s.instances[name] != nil {
			return status.Errorf(codes.AlreadyExists, "Resource '%s' already exists", name)
		}
		if x.Name != "" || x.State != 0 || x.Uid != "" || x.CreateTime != nil || x.BackupCollection != nil {
			return bad("output only fields were sent")
		}
		if len(x.Endpoints) != 1 || len(x.Endpoints[0].Connections) != 1 {
			return bad("one connection is needed")
		}
		link := x.Endpoints[0].Connections[0].GetPscAutoConnection()
		if link.GetProjectId() != "p" || !regexp.MustCompile(`^projects/p/global/networks/[a-z-]+$`).MatchString(link.GetNetwork()) {
			return bad("bad network %q", link.GetNetwork())
		}
		if z := x.ZoneDistributionConfig; z != nil && (z.Mode != pb.ZoneDistributionConfig_SINGLE_ZONE || !strings.HasPrefix(z.Zone, r.Parent[len("projects/p/locations/"):]+"-")) {
			return bad("bad zone")
		}
		if b := x.GetManagedBackupSource(); b != nil && s.backups[b.Backup] == nil {
			return status.Error(codes.NotFound, "no such backup")
		}
		if x.EngineVersion == "" {
			x.EngineVersion = "VALKEY_8_0"
		}
		if x.NodeType == 0 {
			x.NodeType = pb.Instance_HIGHMEM_MEDIUM
		}
		if x.Mode == 0 {
			x.Mode = pb.Instance_CLUSTER
		}
		return checkInstance(x)
	}, func() func() *spb.Status {
		x.Name, x.Uid, x.State, x.CreateTime, x.UpdateTime = name, "uid"+s.next(), pb.Instance_CREATING, made, made
		x.NodeConfig = &pb.NodeConfig{SizeGb: 12.5}
		s.instances[name] = x
		return func() *spb.Status {
			if r.InstanceId == "doomed" {
				delete(s.instances, name)
				return &spb.Status{Code: int32(codes.FailedPrecondition), Message: "The network has no service connection policy."}
			}
			x.State = pb.Instance_ACTIVE
			link := x.Endpoints[0].Connections[0].GetPscAutoConnection()
			first, second := proto.CloneOf(link), proto.CloneOf(link)
			first.IpAddress, second.IpAddress = "10.0.0.5", "10.0.0.6"
			first.Ports = &pb.PscAutoConnection_Port{Port: 6379}
			if x.Mode == pb.Instance_CLUSTER {
				first.ConnectionType = pb.ConnectionType_CONNECTION_TYPE_DISCOVERY
			} else {
				first.ConnectionType, second.ConnectionType = pb.ConnectionType_CONNECTION_TYPE_PRIMARY, pb.ConnectionType_CONNECTION_TYPE_READER
				second.Ports = first.Ports
			}
			x.Endpoints[0].Connections = []*pb.Instance_ConnectionDetail{
				{Connection: &pb.Instance_ConnectionDetail_PscAutoConnection{PscAutoConnection: first}},
				{Connection: &pb.Instance_ConnectionDetail_PscAutoConnection{PscAutoConnection: second}},
			}
			return nil
		}
	})
}

func (s *server) GetInstance(_ context.Context, r *pb.GetInstanceRequest) (*pb.Instance, error) {
	return s.find(r.Name)
}

// page gives two of the names under parent, in order.
func page[T any](all map[string]T, parent, kind, token string) (out []T, next string, lost []string, err error) {
	prefix := parent + "/" + kind + "/"
	if everywhere, ok := strings.CutSuffix(parent, "/-"); ok {
		prefix, lost = everywhere+"/", []string{everywhere + "/us-lost1"}
	}
	var names []string
	for name := range all {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	from := 0
	if token != "" {
		if from, err = strconv.Atoi(token); err != nil || from > len(names) {
			return nil, "", nil, bad("bad page token")
		}
	}
	to := min(from+2, len(names))
	for _, name := range names[from:to] {
		out = append(out, all[name])
	}
	if to < len(names) {
		next = strconv.Itoa(to)
	}
	return out, next, lost, nil
}

func (s *server) ListInstances(_ context.Context, r *pb.ListInstancesRequest) (*pb.ListInstancesResponse, error) {
	all, next, lost, err := page(s.instances, r.Parent, "instances", r.PageToken)
	return &pb.ListInstancesResponse{Instances: all, NextPageToken: next, Unreachable: lost}, err
}

func (s *server) UpdateInstance(_ context.Context, r *pb.UpdateInstanceRequest) (*longrunningpb.Operation, error) {
	name := r.Instance.GetName()
	var x, y *pb.Instance
	return s.start("update", r.RequestId, name, func() (err error) {
		if x, err = s.ready(name); err != nil {
			return err
		}
		if len(r.UpdateMask.GetPaths()) == 0 {
			return bad("no update mask")
		}
		y = proto.CloneOf(x)
		for _, p := range r.UpdateMask.Paths {
			switch p {
			case "labels":
				y.Labels = r.Instance.Labels
			case "shard_count":
				y.ShardCount = r.Instance.ShardCount
			case "replica_count":
				y.ReplicaCount = r.Instance.ReplicaCount
			case "node_type":
				y.NodeType = r.Instance.NodeType
			case "engine_version":
				if r.Instance.EngineVersion < y.EngineVersion {
					return bad("cannot go back to %s", r.Instance.EngineVersion)
				}
				y.EngineVersion = r.Instance.EngineVersion
			case "engine_configs":
				y.EngineConfigs = r.Instance.EngineConfigs
			case "persistence_config":
				y.PersistenceConfig = r.Instance.PersistenceConfig
			case "deletion_protection_enabled":
				y.DeletionProtectionEnabled = r.Instance.DeletionProtectionEnabled
			case "automated_backup_config":
				y.AutomatedBackupConfig = r.Instance.AutomatedBackupConfig
			case "maintenance_policy":
				y.MaintenancePolicy = r.Instance.MaintenancePolicy
			default:
				return bad("cannot update %q", p)
			}
		}
		return checkInstance(y)
	}, func() func() *spb.Status {
		x.State = pb.Instance_UPDATING
		return func() *spb.Status {
			y.UpdateTime = timestamppb.Now()
			s.instances[name] = y
			return nil
		}
	})
}

func (s *server) DeleteInstance(_ context.Context, r *pb.DeleteInstanceRequest) (*longrunningpb.Operation, error) {
	return s.start("delete", r.RequestId, r.Name, func() error {
		x, err := s.ready(r.Name)
		if err == nil && x.GetDeletionProtectionEnabled() {
			err = status.Error(codes.FailedPrecondition, "The instance is protected from deletion.")
		}
		return err
	}, func() func() *spb.Status {
		s.instances[r.Name].State = pb.Instance_DELETING
		return func() *spb.Status { delete(s.instances, r.Name); return nil }
	})
}

func (s *server) GetCertificateAuthority(_ context.Context, r *pb.GetCertificateAuthorityRequest) (*pb.CertificateAuthority, error) {
	name, ok := strings.CutSuffix(r.Name, "/certificateAuthority")
	x, err := s.find(name)
	if err != nil || !ok {
		return nil, err
	}
	out := &pb.CertificateAuthority{Name: r.Name}
	if x.TransitEncryptionMode == pb.Instance_SERVER_AUTHENTICATION {
		out.ServerCa = &pb.CertificateAuthority_ManagedServerCa{ManagedServerCa: &pb.CertificateAuthority_ManagedCertificateAuthority{
			CaCerts: []*pb.CertificateAuthority_ManagedCertificateAuthority_CertChain{{Certificates: []string{"PEM 1", "PEM 2"}}, {Certificates: []string{"PEM 3"}}},
		}}
	}
	return out, nil
}

func (s *server) BackupInstance(_ context.Context, r *pb.BackupInstanceRequest) (*longrunningpb.Operation, error) {
	var x *pb.Instance
	return s.start("backup", "", r.Name, func() (err error) {
		if x, err = s.ready(r.Name); err == nil && r.Ttl != nil && r.Ttl.AsDuration() < 24*time.Hour {
			err = bad("ttl is too short")
		}
		return err
	}, func() func() *spb.Status {
		collection := x.GetBackupCollection()
		if collection == "" {
			place, _, _ := strings.Cut(r.Name, "/instances/")
			collection = place + "/backupCollections/" + x.Uid
			x.BackupCollection = &collection
			s.collections[collection] = &pb.BackupCollection{Name: collection, Instance: r.Name, InstanceUid: x.Uid, CreateTime: made}
		}
		backup := r.GetBackupId()
		if backup == "" {
			backup = "20240102030405_" + s.next()
		}
		ttl := r.Ttl
		if ttl == nil {
			ttl = durationpb.New(100 * 365 * 24 * time.Hour)
		}
		b := &pb.Backup{
			Name: collection + "/backups/" + backup, CreateTime: made, Instance: r.Name, InstanceUid: x.Uid, ExpireTime: timestamppb.New(made.AsTime().Add(ttl.AsDuration())), TotalSizeBytes: 5_000_000_000,
			EngineVersion: x.EngineVersion, NodeType: x.NodeType, ShardCount: x.ShardCount, ReplicaCount: x.GetReplicaCount(), BackupType: pb.Backup_ON_DEMAND, State: pb.Backup_CREATING,
		}
		s.backups[b.Name] = b
		return func() *spb.Status {
			b.State = pb.Backup_ACTIVE
			c := s.collections[collection]
			c.TotalBackupCount++
			c.TotalBackupSizeBytes += b.TotalSizeBytes
			c.LastBackupTime = b.CreateTime
			return nil
		}
	})
}

func (s *server) ListBackupCollections(_ context.Context, r *pb.ListBackupCollectionsRequest) (*pb.ListBackupCollectionsResponse, error) {
	all, next, lost, err := page(s.collections, r.Parent, "backupCollections", r.PageToken)
	return &pb.ListBackupCollectionsResponse{BackupCollections: all, NextPageToken: next, Unreachable: lost}, err
}

func (s *server) ListBackups(_ context.Context, r *pb.ListBackupsRequest) (*pb.ListBackupsResponse, error) {
	if s.collections[r.Parent] == nil {
		return nil, status.Errorf(codes.NotFound, "Resource '%s' was not found", r.Parent)
	}
	all, next, lost, err := page(s.backups, r.Parent, "backups", r.PageToken)
	return &pb.ListBackupsResponse{Backups: all, NextPageToken: next, Unreachable: lost}, err
}

func (s *server) backup(name string) error {
	if s.backups[name] == nil {
		return status.Errorf(codes.NotFound, "Resource '%s' was not found", name)
	}
	return nil
}

func (s *server) GetBackup(_ context.Context, r *pb.GetBackupRequest) (*pb.Backup, error) {
	return s.backups[r.Name], s.backup(r.Name)
}

func (s *server) ExportBackup(_ context.Context, r *pb.ExportBackupRequest) (*longrunningpb.Operation, error) {
	return s.start("export", "", r.Name, func() error {
		if r.GetGcsBucket() != "my-bucket" {
			return bad("bad bucket %q", r.GetGcsBucket())
		}
		return s.backup(r.Name)
	}, func() func() *spb.Status { return func() *spb.Status { return nil } })
}

func (s *server) DeleteBackup(_ context.Context, r *pb.DeleteBackupRequest) (*longrunningpb.Operation, error) {
	return s.start("delete backup", r.RequestId, r.Name, func() error { return s.backup(r.Name) }, func() func() *spb.Status {
		s.backups[r.Name].State = pb.Backup_DELETING
		return func() *spb.Status { delete(s.backups, r.Name); return nil }
	})
}

func main() {
	s := &server{instances: map[string]*pb.Instance{}, collections: map[string]*pb.BackupCollection{}, backups: map[string]*pb.Backup{}, ops: map[string]*operation{}, requests: map[string]*longrunningpb.Operation{}, lost: map[string]bool{}}
	guard := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		md, _ := metadata.FromIncomingContext(ctx)
		if p := md.Get("x-goog-request-params"); len(p) != 1 || !strings.Contains(p[0], "=projects%2Fp%2Flocations%2F") {
			return nil, bad("bad routing header %q", p)
		}
		method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
		if strings.HasPrefix(method, "Get") || strings.HasPrefix(method, "List") {
			s.reads++
			if s.reads%2 == 1 {
				return nil, status.Error(codes.Unavailable, "try again")
			}
		}
		out, err := h(ctx, req)
		if m, ok := out.(proto.Message); ok && err == nil {
			// Taken while the lock is held.
			out = proto.Clone(m)
		}
		return out, err
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(guard))
	pb.RegisterMemorystoreServer(srv, s)
	longrunningpb.RegisterOperationsServer(srv, s)
	fmt.Println(lis.Addr())
	log.Fatal(srv.Serve(lis))
}
