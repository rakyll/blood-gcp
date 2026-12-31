// Secretmanager imitates Google's Secret Manager, which has no emulator, and prints its address.
// It checks what Google documents: names, checksums, etags, sizes and states. Lists come two
// entries at a time, and every other read fails for a moment. Reading a version of the secret
// called "damaged" gives a checksum that does not match.
package main

import (
	"context"
	"fmt"
	"hash/crc32"
	"log"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type entry struct {
	secret   *pb.Secret
	versions []*pb.SecretVersion
	data     [][]byte
}

type server struct {
	pb.UnimplementedSecretManagerServiceServer
	mu      sync.Mutex
	secrets map[string]*entry
	etags   int
	reads   int
}

func (s *server) etag() string {
	s.etags++
	return fmt.Sprintf("\"%x\"", s.etags)
}

func checksum(b []byte) int64 { return int64(crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))) }

func (s *server) find(name string) (*entry, error) {
	if e := s.secrets[name]; e != nil {
		return e, nil
	}
	return nil, status.Errorf(codes.NotFound, "Secret [%s] not found.", name)
}

func (s *server) version(name string) (*entry, int, error) {
	secret, id, _ := strings.Cut(name, "/versions/")
	e, err := s.find(secret)
	if err != nil {
		return nil, 0, err
	}
	n := len(e.versions)
	if id != "latest" {
		if alias, ok := e.secret.VersionAliases[id]; ok {
			n = int(alias)
		} else if n, err = strconv.Atoi(id); err != nil {
			return nil, 0, status.Error(codes.InvalidArgument, "bad version")
		}
	}
	if n < 1 || n > len(e.versions) {
		return nil, 0, status.Errorf(codes.NotFound, "Secret Version [%s] not found.", name)
	}
	return e, n - 1, nil
}

func (s *server) CreateSecret(_ context.Context, r *pb.CreateSecretRequest) (*pb.Secret, error) {
	if !regexp.MustCompile(`^[A-Za-z0-9_-]{1,255}$`).MatchString(r.SecretId) {
		return nil, status.Error(codes.InvalidArgument, "bad secret id")
	}
	regional := strings.Contains(r.Parent, "/locations/")
	if (r.Secret.GetReplication().GetReplication() == nil) != regional {
		return nil, status.Error(codes.InvalidArgument, "replication must be given, except for regional secrets")
	}
	name := r.Parent + "/secrets/" + r.SecretId
	if s.secrets[name] != nil {
		return nil, status.Errorf(codes.AlreadyExists, "Secret [%s] already exists.", name)
	}
	out := proto.CloneOf(r.Secret)
	out.Name, out.CreateTime, out.Etag = name, timestamppb.Now(), s.etag()
	expire(out)
	s.secrets[name] = &entry{secret: out}
	return out, nil
}

func expire(x *pb.Secret) {
	if ttl := x.GetTtl(); ttl != nil {
		x.Expiration = &pb.Secret_ExpireTime{ExpireTime: timestamppb.New(time.Now().Add(ttl.AsDuration()))}
	}
}

func (s *server) GetSecret(_ context.Context, r *pb.GetSecretRequest) (*pb.Secret, error) {
	e, err := s.find(r.Name)
	if err != nil {
		return nil, err
	}
	return e.secret, nil
}

func (s *server) UpdateSecret(_ context.Context, r *pb.UpdateSecretRequest) (*pb.Secret, error) {
	e, err := s.find(r.Secret.GetName())
	if err != nil {
		return nil, err
	}
	if r.Secret.Etag != "" && r.Secret.Etag != e.secret.Etag {
		return nil, status.Error(codes.FailedPrecondition, "the etag does not match")
	}
	out := proto.CloneOf(e.secret)
	for _, p := range r.UpdateMask.GetPaths() {
		switch p {
		case "labels":
			out.Labels = r.Secret.Labels
		case "annotations":
			out.Annotations = r.Secret.Annotations
		case "topics":
			out.Topics = r.Secret.Topics
		case "expire_time", "ttl":
			out.Expiration = r.Secret.Expiration
			expire(out)
		case "version_aliases":
			out.VersionAliases = r.Secret.VersionAliases
		default:
			return nil, status.Errorf(codes.InvalidArgument, "cannot update %q", p)
		}
	}
	out.Etag = s.etag()
	e.secret = out
	return out, nil
}

func (s *server) DeleteSecret(_ context.Context, r *pb.DeleteSecretRequest) (*emptypb.Empty, error) {
	e, err := s.find(r.Name)
	if err != nil {
		return nil, err
	}
	if r.Etag != "" && r.Etag != e.secret.Etag {
		return nil, status.Error(codes.FailedPrecondition, "the etag does not match")
	}
	delete(s.secrets, r.Name)
	return &emptypb.Empty{}, nil
}

// page returns two of the items from token on, and the token of the next page.
func page[T any](items []T, token string) ([]T, string) {
	from, _ := strconv.Atoi(token)
	to := min(from+2, len(items))
	if to == len(items) {
		return items[from:], ""
	}
	return items[from:to], strconv.Itoa(to)
}

func (s *server) ListSecrets(_ context.Context, r *pb.ListSecretsRequest) (*pb.ListSecretsResponse, error) {
	var names []string
	for name := range s.secrets {
		if strings.HasPrefix(name, r.Parent+"/secrets/") && strings.Contains(name, strings.TrimPrefix(r.Filter, "name:")) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	names, next := page(names, r.PageToken)
	out := &pb.ListSecretsResponse{NextPageToken: next}
	for _, name := range names {
		out.Secrets = append(out.Secrets, s.secrets[name].secret)
	}
	return out, nil
}

func (s *server) AddSecretVersion(_ context.Context, r *pb.AddSecretVersionRequest) (*pb.SecretVersion, error) {
	e, err := s.find(r.Parent)
	if err != nil {
		return nil, err
	}
	data := r.Payload.GetData()
	if len(data) > 65536 {
		return nil, status.Error(codes.InvalidArgument, "the payload is too large")
	}
	if r.Payload.DataCrc32C == nil || *r.Payload.DataCrc32C != checksum(data) {
		return nil, status.Error(codes.InvalidArgument, "the checksum is missing or does not match")
	}
	v := &pb.SecretVersion{
		Name:       fmt.Sprintf("%s/versions/%d", r.Parent, len(e.versions)+1),
		CreateTime: timestamppb.Now(), State: pb.SecretVersion_ENABLED, Etag: s.etag(), ClientSpecifiedPayloadChecksum: true,
	}
	e.versions, e.data = append(e.versions, v), append(e.data, data)
	return v, nil
}

func (s *server) GetSecretVersion(_ context.Context, r *pb.GetSecretVersionRequest) (*pb.SecretVersion, error) {
	e, i, err := s.version(r.Name)
	if err != nil {
		return nil, err
	}
	return e.versions[i], nil
}

func (s *server) ListSecretVersions(_ context.Context, r *pb.ListSecretVersionsRequest) (*pb.ListSecretVersionsResponse, error) {
	e, err := s.find(r.Parent)
	if err != nil {
		return nil, err
	}
	all := slices.Clone(e.versions)
	slices.Reverse(all)
	if state, ok := strings.CutPrefix(r.Filter, "state:"); ok {
		all = slices.DeleteFunc(all, func(v *pb.SecretVersion) bool { return v.State.String() != state })
	}
	some, next := page(all, r.PageToken)
	return &pb.ListSecretVersionsResponse{Versions: some, NextPageToken: next}, nil
}

func (s *server) AccessSecretVersion(_ context.Context, r *pb.AccessSecretVersionRequest) (*pb.AccessSecretVersionResponse, error) {
	e, i, err := s.version(r.Name)
	if err != nil {
		return nil, err
	}
	if st := e.versions[i].State; st != pb.SecretVersion_ENABLED {
		return nil, status.Errorf(codes.FailedPrecondition, "Secret Version [%s] is in %v state.", e.versions[i].Name, st)
	}
	sum := checksum(e.data[i])
	if strings.HasSuffix(e.secret.Name, "/damaged") {
		sum ^= 1
	}
	return &pb.AccessSecretVersionResponse{Name: e.versions[i].Name, Payload: &pb.SecretPayload{Data: e.data[i], DataCrc32C: &sum}}, nil
}

func (s *server) set(name string, state pb.SecretVersion_State) (*pb.SecretVersion, error) {
	e, i, err := s.version(name)
	if err != nil {
		return nil, err
	}
	v := e.versions[i]
	if v.State == pb.SecretVersion_DESTROYED {
		return nil, status.Error(codes.FailedPrecondition, "the version was destroyed")
	}
	v.State, v.Etag = state, s.etag()
	if state == pb.SecretVersion_DESTROYED {
		v.DestroyTime = timestamppb.Now()
		e.data[i] = nil
	}
	return v, nil
}

func (s *server) EnableSecretVersion(_ context.Context, r *pb.EnableSecretVersionRequest) (*pb.SecretVersion, error) {
	return s.set(r.Name, pb.SecretVersion_ENABLED)
}

func (s *server) DisableSecretVersion(_ context.Context, r *pb.DisableSecretVersionRequest) (*pb.SecretVersion, error) {
	return s.set(r.Name, pb.SecretVersion_DISABLED)
}

func (s *server) DestroySecretVersion(_ context.Context, r *pb.DestroySecretVersionRequest) (*pb.SecretVersion, error) {
	return s.set(r.Name, pb.SecretVersion_DESTROYED)
}

func main() {
	s := &server{secrets: map[string]*entry{}}
	guard := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		md, _ := metadata.FromIncomingContext(ctx)
		if p := md.Get("x-goog-request-params"); len(p) != 1 || !strings.Contains(p[0], "=projects%2F") {
			return nil, status.Errorf(codes.InvalidArgument, "bad routing header %q", p)
		}
		method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
		if strings.HasPrefix(method, "Get") || strings.HasPrefix(method, "List") || strings.HasPrefix(method, "Access") {
			s.reads++
			if s.reads%2 == 1 {
				return nil, status.Error(codes.Unavailable, "try again")
			}
		}
		return h(ctx, req)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(guard))
	pb.RegisterSecretManagerServiceServer(srv, s)
	fmt.Println(lis.Addr())
	log.Fatal(srv.Serve(lis))
}
