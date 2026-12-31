// Compute imitates Google's Compute Engine, which has no emulator, and prints its address.
//
// It reads requests with Google's own message types, so a field that does not exist or has the
// wrong type is refused. Of every four requests one is turned away for a moment, and one is
// carried out but loses its reply; changes must carry a request ID, by which it recognises those
// it gets twice. Operations take a few looks to finish, and what they do shows only then. Lists
// come two at a time. A machine called "doomed" finds no room in its zone.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	pb "cloud.google.com/go/compute/apiv1/computepb"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const site = "https://www.googleapis.com/compute/v1/"

type failure struct {
	code            int
	reason, message string
}

type operation struct {
	pb    *pb.Operation
	looks int
	do    func() *failure
}

type server struct {
	mu         sync.Mutex
	calls      int
	nextID     uint64
	things     map[string]proto.Message // by path, such as projects/p/zones/z/instances/a
	operations map[string]*operation
	requests   map[string]string // the operation each request ID started
	bodies     map[string]string
}

var (
	itemPath = regexp.MustCompile(`^(projects/[a-z0-9-]+/(?:zones/[a-z0-9-]+|regions/[a-z0-9-]+|global))/([A-Za-z]+)(?:/([a-z0-9-]+))?(?:/([A-Za-z0-9-]+))?$`)
	uuid     = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	partial  = regexp.MustCompile(`^(projects/[a-z0-9-]+/)?(zones/[a-z0-9-]+|regions/[a-z0-9-]+|global)/[A-Za-z]+/[a-z0-9./-]+$`)
)

func empty(kind string) proto.Message {
	switch kind {
	case "instances":
		return &pb.Instance{}
	case "disks":
		return &pb.Disk{}
	case "snapshots":
		return &pb.Snapshot{}
	case "images":
		return &pb.Image{}
	case "firewalls":
		return &pb.Firewall{}
	case "addresses":
		return &pb.Address{}
	}
	return nil
}

// set and get reach a field by its name in the JSON.
func set(m proto.Message, field string, value any) {
	have, _ := protojson.Marshal(m)
	var all map[string]any
	json.Unmarshal(have, &all)
	all[field] = value
	b, _ := json.Marshal(all)
	proto.Reset(m)
	if err := protojson.Unmarshal(b, m); err != nil {
		log.Fatalf("%s: %v", field, err)
	}
}

func get(m proto.Message, field string) any {
	b, _ := protojson.Marshal(m)
	var all map[string]any
	json.Unmarshal(b, &all)
	return all[field]
}

func bad(message string) *failure { return &failure{400, "invalid", message} }

func (s *server) id() uint64 { s.nextID++; return s.nextID }

// fill completes a new thing as Google would.
func (s *server) fill(scope, kind, path string, m proto.Message) *failure {
	set(m, "id", fmt.Sprint(s.id()))
	set(m, "creationTimestamp", "2024-01-02T03:04:05.678-08:00")
	set(m, "selfLink", site+path)
	project := strings.Join(strings.Split(scope, "/")[:2], "/")
	full := func(ref string) string {
		if strings.HasPrefix(ref, "projects/") {
			return site + ref
		}
		return site + project + "/" + ref
	}
	switch x := m.(type) {
	case *pb.Instance:
		if !partial.MatchString(x.GetMachineType()) || len(x.Disks) == 0 || !x.Disks[0].GetBoot() || len(x.NetworkInterfaces) == 0 {
			return bad("the machine lacks a machine type, boot disk or network")
		}
		x.MachineType, x.Zone, x.Status = proto.String(full(x.GetMachineType())), proto.String(site+scope), proto.String("RUNNING")
		x.LastStartTimestamp = x.CreationTimestamp
		x.LabelFingerprint = proto.String("l0")
		if x.Metadata == nil {
			x.Metadata = &pb.Metadata{}
		}
		if x.Tags == nil {
			x.Tags = &pb.Tags{}
		}
		x.Metadata.Fingerprint, x.Tags.Fingerprint = proto.String("m0"), proto.String("t0")
		for i, d := range x.Disks {
			if p := d.InitializeParams; p != nil {
				if d.GetType() != "SCRATCH" {
					if !partial.MatchString(p.GetSourceImage()) && !partial.MatchString(p.GetSourceSnapshot()) {
						return bad("a new disk needs an image or a snapshot")
					}
					name := p.GetDiskName()
					if name == "" {
						name = x.GetName()
					}
					disk := &pb.Disk{Name: &name, SizeGb: p.DiskSizeGb, Type: p.DiskType, SourceImage: p.SourceImage, Labels: p.Labels}
					if disk.SizeGb == nil {
						disk.SizeGb = proto.Int64(10)
					}
					if disk.Type == nil {
						disk.Type = proto.String(strings.TrimPrefix(scope, project+"/") + "/diskTypes/pd-standard")
					}
					path := scope + "/disks/" + name
					if f := s.fill(scope, "disks", path, disk); f != nil {
						return f
					}
					disk.Users = []string{x.GetSelfLink()}
					s.things[path] = disk
					d.Source, d.DiskSizeGb = disk.SelfLink, disk.SizeGb
				}
				d.InitializeParams = nil
			} else if !partial.MatchString(d.GetSource()) {
				return bad("a disk needs a source")
			} else {
				d.Source = proto.String(full(d.GetSource()))
			}
			if d.DeviceName == nil {
				d.DeviceName = proto.String(fmt.Sprintf("persistent-disk-%d", i))
			}
		}
		for _, n := range x.NetworkInterfaces {
			if n.Network == nil && n.Subnetwork == nil {
				return bad("an interface needs a network")
			}
			if n.Network != nil {
				n.Network = proto.String(full(n.GetNetwork()))
			}
			if n.Subnetwork != nil {
				n.Subnetwork = proto.String(full(n.GetSubnetwork()))
			}
			if n.NetworkIP == nil {
				n.NetworkIP = proto.String("10.0.0.2")
			}
			for _, a := range n.AccessConfigs {
				if a.GetType() != "ONE_TO_ONE_NAT" {
					return bad("bad access config")
				}
				if a.NatIP == nil {
					a.NatIP = proto.String("203.0.113.7")
				}
			}
		}
		for _, a := range x.GuestAccelerators {
			a.AcceleratorType = proto.String(full(a.GetAcceleratorType()))
		}
	case *pb.Disk:
		if x.SizeGb == nil {
			x.SizeGb = proto.Int64(10)
		}
		if x.Type == nil {
			x.Type = proto.String(strings.TrimPrefix(scope, project+"/") + "/diskTypes/pd-standard")
		}
		x.Type, x.Zone, x.Status = proto.String(full(x.GetType())), proto.String(site+scope), proto.String("READY")
		if x.SourceImage != nil {
			x.SourceImage = proto.String(full(x.GetSourceImage()))
		}
		if x.SourceSnapshot != nil {
			x.SourceSnapshot = proto.String(full(x.GetSourceSnapshot()))
		}
	case *pb.Snapshot:
		x.Status, x.StorageBytes = proto.String("READY"), proto.Int64(5_000_000_000)
	case *pb.Image:
		if (x.SourceDisk == nil) == (x.SourceSnapshot == nil) {
			return bad("an image needs one source")
		}
		x.Status, x.DiskSizeGb, x.Architecture = proto.String("READY"), proto.Int64(10), proto.String("X86_64")
		if x.SourceDisk != nil {
			x.SourceDisk = proto.String(full(x.GetSourceDisk()))
		}
	case *pb.Firewall:
		x.Network = proto.String(full(x.GetNetwork()))
	case *pb.Address:
		x.Status = proto.String("RESERVED")
		if x.Address == nil {
			x.Address = proto.String("203.0.113.9")
		}
		if strings.Contains(scope, "/regions/") {
			x.Region = proto.String(site + scope)
		}
	}
	return nil
}

func decode(body []byte, m proto.Message) *failure {
	if err := protojson.Unmarshal(body, m); err != nil {
		return bad(err.Error())
	}
	return nil
}

func status(x *pb.Instance, want ...string) *failure {
	if slices.Contains(want, x.GetStatus()) {
		return nil
	}
	return &failure{400, "resourceNotReady", "the machine is " + x.GetStatus()}
}

func stale(have, got *string) *failure {
	if got == nil || *have != *got {
		return &failure{412, "conditionNotMet", "the fingerprint does not match"}
	}
	*have += "x"
	return nil
}

// act checks what is asked of a thing, and returns what the operation will do.
func (s *server) act(scope, path, verb string, m proto.Message, r *http.Request, body []byte) (func(), *failure) {
	q := r.URL.Query()
	switch x := m.(type) {
	case *pb.Instance:
		become := func(to string) func() { return func() { x.Status = &to } }
		switch verb {
		case "start":
			return func() {
				x.Status = proto.String("RUNNING")
				x.LastStartTimestamp = proto.String("2024-02-02T00:00:00Z")
			}, status(x, "TERMINATED")
		case "stop":
			return func() {
				x.Status = proto.String("TERMINATED")
				x.LastStopTimestamp = proto.String("2024-02-01T00:00:00Z")
			}, status(x, "RUNNING", "SUSPENDED")
		case "reset":
			return become("RUNNING"), status(x, "RUNNING")
		case "suspend":
			return become("SUSPENDED"), status(x, "RUNNING")
		case "resume":
			return become("RUNNING"), status(x, "SUSPENDED")
		case "setLabels":
			var in pb.InstancesSetLabelsRequest
			if f := decode(body, &in); f != nil {
				return nil, f
			}
			return func() { x.Labels = in.Labels }, stale(x.LabelFingerprint, in.LabelFingerprint)
		case "setMetadata":
			var in pb.Metadata
			if f := decode(body, &in); f != nil {
				return nil, f
			}
			return func() { x.Metadata.Items = in.Items }, stale(x.Metadata.Fingerprint, in.Fingerprint)
		case "setTags":
			var in pb.Tags
			if f := decode(body, &in); f != nil {
				return nil, f
			}
			return func() { x.Tags.Items = in.Items }, stale(x.Tags.Fingerprint, in.Fingerprint)
		case "setMachineType":
			var in pb.InstancesSetMachineTypeRequest
			if f := decode(body, &in); f != nil {
				return nil, f
			}
			return func() { x.MachineType = proto.String(site + "projects/p/" + in.GetMachineType()) }, status(x, "TERMINATED")
		case "setDeletionProtection":
			on, err := strconv.ParseBool(q.Get("deletionProtection"))
			if err != nil {
				return nil, bad("deletionProtection")
			}
			return func() { x.DeletionProtection = &on }, nil
		case "attachDisk":
			var in pb.AttachedDisk
			if f := decode(body, &in); f != nil {
				return nil, f
			}
			disk, ok := s.things[strings.Join(strings.Split(scope, "/")[:2], "/")+"/"+in.GetSource()].(*pb.Disk)
			if !ok {
				return nil, &failure{404, "notFound", "The disk was not found"}
			}
			in.Source, in.DiskSizeGb = disk.SelfLink, disk.SizeGb
			return func() { x.Disks = append(x.Disks, &in); disk.Users = []string{x.GetSelfLink()} }, nil
		case "detachDisk":
			i := slices.IndexFunc(x.Disks, func(d *pb.AttachedDisk) bool { return d.GetDeviceName() == q.Get("deviceName") })
			if i < 0 {
				return nil, bad("No attached disk found with that device name")
			}
			return func() { x.Disks = slices.Delete(x.Disks, i, i+1) }, nil
		}
	case *pb.Disk:
		switch verb {
		case "resize":
			var in pb.DisksResizeRequest
			if f := decode(body, &in); f != nil {
				return nil, f
			}
			if in.GetSizeGb() <= x.GetSizeGb() {
				return nil, bad("disks can only grow")
			}
			return func() { x.SizeGb = in.SizeGb }, nil
		case "createSnapshot":
			in := &pb.Snapshot{}
			if f := decode(body, in); f != nil {
				return nil, f
			}
			project := strings.Join(strings.Split(scope, "/")[:2], "/")
			to := project + "/global/snapshots/" + in.GetName()
			if s.things[to] != nil {
				return nil, &failure{409, "alreadyExists", "The snapshot already exists"}
			}
			in.SourceDisk, in.DiskSizeGb = x.SelfLink, x.SizeGb
			s.fill(project+"/global", "snapshots", to, in)
			return func() { s.things[to] = in }, nil
		}
	}
	return nil, &failure{404, "notFound", "no such method: " + verb}
}

// begin starts an operation; do is run when it finishes.
func (s *server) begin(scope string, do func() *failure) *operation {
	name := fmt.Sprintf("operation-%d", s.id())
	op := &operation{do: do, pb: &pb.Operation{Name: &name, Status: pb.Operation_PENDING.Enum()}}
	if strings.Contains(scope, "/zones/") {
		op.pb.Zone = proto.String(site + scope)
	} else if strings.Contains(scope, "/regions/") {
		op.pb.Region = proto.String(site + scope)
	}
	s.operations[scope+"/operations/"+name] = op
	return op
}

func (s *server) handle(r *http.Request, body []byte) (any, *failure) {
	path := strings.TrimPrefix(r.URL.Path, "/compute/v1/")
	q := r.URL.Query()
	if op := s.operations[path]; op != nil {
		op.looks++
		if op.looks == 1 {
			op.pb.Status, op.pb.Progress = pb.Operation_RUNNING.Enum(), proto.Int32(40)
		} else if op.do != nil {
			f := op.do()
			op.do = nil
			op.pb.Status, op.pb.Progress = pb.Operation_DONE.Enum(), proto.Int32(100)
			if f != nil {
				op.pb.HttpErrorStatusCode = proto.Int32(int32(f.code))
				op.pb.Error = &pb.Error{Errors: []*pb.Errors{{Code: &f.reason, Message: &f.message}}}
			}
		}
		return op.pb, nil
	}
	if r.Method == "GET" && (strings.HasSuffix(path, "/zones") || strings.HasSuffix(path, "/aggregated/instances")) {
		return s.list(path, q.Get("filter"), q.Get("pageToken"))
	}
	m := itemPath.FindStringSubmatch(path)
	if m == nil {
		return nil, &failure{404, "notFound", "no such path: " + path}
	}
	scope, kind, name, verb := m[1], m[2], m[3], m[4]
	if kind == "images" && name == "family" {
		var newest *pb.Image
		for _, x := range s.under(scope + "/images/") {
			if x := x.(*pb.Image); x.GetFamily() == verb && x.Deprecated == nil && (newest == nil || x.GetId() > newest.GetId()) {
				newest = x
			}
		}
		if newest == nil {
			return nil, &failure{404, "notFound", "The family was not found"}
		}
		return newest, nil
	}
	if r.Method == "GET" {
		if name == "" {
			return s.list(path, q.Get("filter"), q.Get("pageToken"))
		}
		x := s.things[scope+"/"+kind+"/"+name]
		if x == nil {
			return nil, &failure{404, "notFound", "The resource '" + path + "' was not found"}
		}
		if verb == "serialPort" {
			all := "booting\nready\n"
			from, _ := strconv.Atoi(q.Get("start"))
			return &pb.SerialPortOutput{Contents: proto.String(all[min(from, len(all)):]), Next: proto.Int64(int64(len(all)))}, nil
		}
		return x, nil
	}

	id := q.Get("requestId")
	if !uuid.MatchString(id) {
		return nil, bad("no request ID")
	}
	if before := s.requests[id]; before != "" {
		if s.bodies[id] != r.Method+path+string(body) {
			return nil, bad("the request ID was used for something else")
		}
		return s.operations[before].pb, nil
	}
	var do func() *failure
	key := scope + "/" + kind + "/" + name
	switch {
	case name == "" && r.Method == "POST":
		x := empty(kind)
		if x == nil {
			return nil, &failure{404, "notFound", "nothing like that can be made"}
		}
		if f := decode(body, x); f != nil {
			return nil, f
		}
		key += fmt.Sprint(get(x, "name"))
		if s.things[key] != nil {
			return nil, &failure{409, "alreadyExists", "The resource '" + key + "' already exists"}
		}
		if strings.HasSuffix(key, "/doomed") {
			do = func() *failure {
				return &failure{503, "ZONE_RESOURCE_POOL_EXHAUSTED", "The zone does not have enough resources available."}
			}
			break
		}
		if f := s.fill(scope, kind, key, x); f != nil {
			return nil, f
		}
		do = func() *failure { s.things[key] = x; return nil }
	case s.things[key] == nil:
		return nil, &failure{404, "notFound", "The resource '" + key + "' was not found"}
	case r.Method == "PUT" && kind == "firewalls":
		x := &pb.Firewall{}
		if f := decode(body, x); f != nil {
			return nil, f
		}
		s.fill(scope, kind, key, x)
		do = func() *failure { s.things[key] = x; return nil }
	case r.Method == "DELETE":
		if x, ok := s.things[key].(*pb.Instance); ok {
			if x.GetDeletionProtection() {
				return nil, &failure{400, "resourceInUseByAnotherResource", "the machine is protected"}
			}
			do = func() *failure {
				for _, d := range x.Disks {
					if d.GetAutoDelete() {
						delete(s.things, strings.TrimPrefix(d.GetSource(), site))
					}
				}
				delete(s.things, key)
				return nil
			}
			break
		}
		if x, ok := s.things[key].(*pb.Disk); ok && len(x.Users) > 0 {
			return nil, &failure{400, "resourceInUseByAnotherResource", "the disk is attached"}
		}
		do = func() *failure { delete(s.things, key); return nil }
	case r.Method == "POST" && verb != "":
		change, f := s.act(scope, path, verb, s.things[key], r, body)
		if f != nil {
			return nil, f
		}
		do = func() *failure { change(); return nil }
	default:
		return nil, &failure{405, "invalid", "bad method"}
	}
	op := s.begin(scope, do)
	s.requests[id] = scope + "/operations/" + op.pb.GetName()
	s.bodies[id] = r.Method + path + string(body)
	return op.pb, nil
}

func (s *server) under(prefix string) []proto.Message {
	var keys []string
	for k := range s.things {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	var out []proto.Message
	for _, k := range keys {
		out = append(out, s.things[k])
	}
	return out
}

func raw(m proto.Message) json.RawMessage {
	b, err := protojson.Marshal(m)
	if err != nil {
		log.Fatal(err)
	}
	return b
}

func (s *server) list(path, filter, token string) (any, *failure) {
	var all []proto.Message
	project, _, aggregated := strings.Cut(path, "/aggregated/")
	switch {
	case aggregated:
		for _, x := range s.under(project + "/zones/") {
			if _, ok := x.(*pb.Instance); ok {
				all = append(all, x)
			}
		}
	case strings.HasSuffix(path, "/zones"):
		for i, z := range []string{"europe-west1-b", "europe-west1-c", "us-east1-b"} {
			state := []string{"UP", "UP", "DOWN"}[i]
			all = append(all, &pb.Zone{Name: &z, Region: proto.String(site + project + "/regions/" + z[:len(z)-2]), Status: &state})
		}
	default:
		all = s.under(path + "/")
	}
	if filter != "" {
		key, value, ok := strings.Cut(strings.TrimPrefix(filter, "labels."), "=")
		if !ok {
			return nil, bad("bad filter")
		}
		all = slices.DeleteFunc(all, func(m proto.Message) bool {
			if strings.HasPrefix(filter, "labels.") {
				labels, _ := get(m, "labels").(map[string]any)
				return labels[key] != value
			}
			return get(m, key) != value
		})
	}
	from, _ := strconv.Atoi(token)
	to := min(from+2, len(all))
	out := map[string]any{"kind": "compute#list"}
	if to < len(all) {
		out["nextPageToken"] = strconv.Itoa(to)
	}
	if aggregated {
		items := map[string]any{"zones/us-east1-b": map[string]any{"warning": map[string]string{"code": "NO_RESULTS_ON_PAGE", "message": "nothing"}}}
		for _, x := range all[from:to] {
			zone := strings.TrimPrefix(x.(*pb.Instance).GetZone(), site+project+"/")
			have, _ := items[zone].(map[string][]json.RawMessage)
			if have == nil {
				have = map[string][]json.RawMessage{}
			}
			have["instances"] = append(have["instances"], raw(x))
			items[zone] = have
		}
		out["items"] = items
	} else if to > from { // Google leaves out an empty list
		var items []json.RawMessage
		for _, x := range all[from:to] {
			items = append(items, raw(x))
		}
		out["items"] = items
	}
	return out, nil
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	refuse := func(f *failure) {
		w.WriteHeader(f.code)
		json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": f.code, "message": f.message, "errors": []map[string]string{{"reason": f.reason, "message": f.message}}}})
	}
	s.calls++
	if s.calls%4 == 1 {
		refuse(&failure{503, "backendError", "try again"})
		return
	}
	out, f := s.handle(r, body)
	switch {
	case f != nil:
		log.Printf("%s %s: %s", r.Method, r.URL, f.message)
		refuse(f)
	case s.calls%4 == 3:
		refuse(&failure{502, "", "the reply was lost"})
	default:
		if m, ok := out.(proto.Message); ok {
			out = raw(m)
		}
		json.NewEncoder(w).Encode(out)
	}
}

func main() {
	s := &server{things: map[string]proto.Message{}, operations: map[string]*operation{}, requests: map[string]string{}, bodies: map[string]string{}}
	for _, name := range []string{"debian-12-v1", "debian-12-v2", "debian-12-v3"} {
		path := "projects/debian-cloud/global/images/" + name
		x := &pb.Image{Name: &name, Family: proto.String("debian-12"), Status: proto.String("READY"), DiskSizeGb: proto.Int64(10), SelfLink: proto.String(site + path), Id: proto.Uint64(s.id())}
		if name == "debian-12-v3" {
			x.Deprecated = &pb.DeprecationStatus{State: proto.String("DEPRECATED")}
		}
		s.things[path] = x
	}
	for i, name := range []string{"e2-medium", "e2-micro", "t2a-standard-1"} {
		s.things["projects/p/zones/europe-west1-b/machineTypes/"+name] = &pb.MachineType{Name: &name, Description: proto.String("d"), GuestCpus: proto.Int32(2), MemoryMb: proto.Int32(1024), Architecture: proto.String([]string{"X86_64", "X86_64", "ARM64"}[i])}
	}
	s.things["projects/p/global/networks/default"] = &pb.Network{Name: proto.String("default"), AutoCreateSubnetworks: proto.Bool(true), Subnetworks: []string{site + "projects/p/regions/europe-west1/subnetworks/default"}, Id: proto.Uint64(18446744073709551615)}
	s.things["projects/p/regions/europe-west1/subnetworks/default"] = &pb.Subnetwork{Name: proto.String("default"), Network: proto.String(site + "projects/p/global/networks/default"), IpCidrRange: proto.String("10.132.0.0/20"), PrivateIpGoogleAccess: proto.Bool(true), SelfLink: proto.String(site + "projects/p/regions/europe-west1/subnetworks/default"), Id: proto.Uint64(7)}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(lis.Addr())
	log.Fatal(http.Serve(lis, s))
}
