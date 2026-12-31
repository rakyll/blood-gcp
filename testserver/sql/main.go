// Sql imitates Google's Cloud SQL, which has no emulator, and prints its address.
//
// It checks requests with Google's own message types, so a field that does not exist or has the
// wrong type is refused. Of every four requests one is turned away for a moment, and one that only
// reads loses its reply. A change loses its reply, although it is carried out, if it is about
// something called "lost". An instance takes one change at a time. Operations take a look to finish,
// and what they do shows only then. Lists come two at a time. The region "nowhere" has no room.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "cloud.google.com/go/sql/apiv1/sqlpb"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type object = map[string]any

type failure struct {
	code            int
	reason, message string
}

type operation struct {
	json     object
	instance string
	looks    int
	do       func() *failure
}

// instance is one, with what is in it. History says what it held when.
type instance struct {
	json      object
	databases map[string]object
	users     map[string]object // by name@host
	backups   []object          // the oldest first
	saved     map[string]map[string]object
}

type server struct {
	mu         sync.Mutex
	calls      int
	nextID     int
	instances  map[string]*instance
	operations []*operation
	files      map[string]object // what was exported, by address
}

func bad(message string) *failure { return &failure{400, "invalid", message} }

func missing(what string) *failure { return &failure{404, "notFound", what + " does not exist."} }

// check refuses what is not such a message.
func check(v any, m proto.Message) *failure {
	b, _ := json.Marshal(v)
	if err := protojson.Unmarshal(b, m); err != nil {
		return bad(err.Error())
	}
	return nil
}

func decode(body []byte, m proto.Message) (object, *failure) {
	var out object
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, bad("not JSON: " + err.Error())
	}
	return out, check(without(out), m)
}

// without leaves out the nulls, which mean that something is to be removed.
func without(o object) object {
	out := object{}
	for k, v := range o {
		if x, ok := v.(object); ok {
			v = without(x)
		}
		if v != nil {
			out[k] = v
		}
	}
	return out
}

// merge changes only what a patch names.
func merge(into, patch object) {
	for k, v := range patch {
		if v == nil {
			delete(into, k)
		} else if x, ok := v.(object); ok {
			have, _ := into[k].(object)
			if have == nil {
				have = object{}
			}
			merge(have, x)
			into[k] = have
		} else {
			into[k] = v
		}
	}
}

func clone(o object) object {
	b, _ := json.Marshal(o)
	var out object
	json.Unmarshal(b, &out)
	return out
}

// at reaches something inside, such as at(x, "settings", "tier").
func at(o object, path ...string) any {
	var v any = o
	for _, k := range path {
		m, _ := v.(object)
		v = m[k]
	}
	return v
}

func text(o object, path ...string) string { s, _ := at(o, path...).(string); return s }

func flag(o object, path ...string) bool { b, _ := at(o, path...).(bool); return b }

func (s *server) id() int { s.nextID++; return s.nextID }

// valid refuses settings that Google would.
func valid(x object) *failure {
	if f := check(x, &pb.DatabaseInstance{}); f != nil {
		return f
	}
	b := func(k string) bool { return flag(x, "settings", "backupConfiguration", k) }
	mysql := strings.HasPrefix(text(x, "databaseVersion"), "MYSQL_")
	switch {
	case text(x, "databaseVersion") == "" || text(x, "settings", "tier") == "":
		return bad("Missing parameter: databaseVersion or tier.")
	case b("binaryLogEnabled") && !mysql, b("pointInTimeRecoveryEnabled") && mysql:
		return bad("Wrong kind of log for this database.")
	case !flag(x, "settings", "ipConfiguration", "ipv4Enabled") && text(x, "settings", "ipConfiguration", "privateNetwork") == "":
		return bad("At least one of Public IP, Private IP or PSC connectivity must be enabled.")
	}
	size, _ := strconv.Atoi(text(x, "settings", "dataDiskSizeGb"))
	if size < 10 {
		return bad("The disk is too small.")
	}
	networks, _ := at(x, "settings", "ipConfiguration", "authorizedNetworks").([]any)
	for _, n := range networks {
		if _, err := netip.ParsePrefix(text(n.(object), "value")); err != nil {
			return bad(err.Error())
		}
	}
	return nil
}

// fresh completes a new instance as Google would.
func (s *server) fresh(name string, x object) {
	given := clone(x)
	ip := []any{object{"type": "PRIMARY", "ipAddress": "203.0.113.7"}, object{"type": "OUTGOING", "ipAddress": "203.0.113.8"}}
	for k := range x {
		delete(x, k)
	}
	merge(x, object{
		"kind": "sql#instance", "region": "us-central1", "project": "p", "instanceType": "CLOUD_SQL_INSTANCE", "backendType": "SECOND_GEN",
		"settings": object{
			"kind": "sql#settings", "edition": "ENTERPRISE", "availabilityType": "ZONAL", "dataDiskSizeGb": "10", "dataDiskType": "PD_SSD", "storageAutoResize": true, "activationPolicy": "ALWAYS",
			"ipConfiguration": object{"ipv4Enabled": true}, "backupConfiguration": object{"kind": "sql#backupConfiguration", "enabled": false, "startTime": "05:00", "backupRetentionSettings": object{"retentionUnit": "COUNT", "retainedBackups": 7}},
		},
	})
	merge(x, given)
	delete(x, "rootPassword")
	version := text(x, "databaseVersion")
	merge(x, object{
		"name": name, "state": "PENDING_CREATE", "connectionName": "p:" + text(x, "region") + ":" + name, "createTime": "2024-01-02T03:04:05.678Z", "databaseInstalledVersion": version + "_5",
		"serviceAccountEmailAddress": "p1-x@gcp-sa-cloud-sql.iam.gserviceaccount.com", "serverCaCert": object{"cert": "-----BEGIN CERTIFICATE-----\n", "commonName": "C=US"}, "ipAddresses": ip,
		"settings": object{"settingsVersion": "1"},
	})
}

func newInstance(x object) *instance {
	return &instance{json: x, databases: map[string]object{}, users: map[string]object{}, saved: map[string]map[string]object{}}
}

func bump(x object) {
	v, _ := strconv.Atoi(text(x, "settings", "settingsVersion"))
	x["settings"].(object)["settingsVersion"] = strconv.Itoa(v + 1)
}

// begin starts an operation; do is run when it finishes.
func (s *server) begin(name, kind string, do func() *failure) (any, *failure) {
	for _, op := range s.operations {
		if op.instance == name && op.do != nil {
			return nil, &failure{409, "operationInProgress", "Operation failed because another operation was already in progress."}
		}
	}
	op := &operation{instance: name, do: do, json: object{"kind": "sql#operation", "name": fmt.Sprintf("op-%d", s.id()), "status": "PENDING", "operationType": kind, "targetId": name, "targetProject": "p", "insertTime": "2024-02-01T00:00:00Z"}}
	s.operations = append(s.operations, op)
	return op.json, nil
}

func (s *server) look(op *operation) {
	op.looks++
	if op.do == nil {
		return
	}
	if op.looks == 1 {
		op.json["status"], op.json["startTime"] = "RUNNING", "2024-02-01T00:00:01Z"
		return
	}
	f := op.do()
	op.do = nil
	op.json["status"], op.json["endTime"] = "DONE", "2024-02-01T00:00:02.5Z"
	if f != nil {
		op.json["error"] = object{"kind": "sql#operationErrors", "errors": []any{object{"kind": "sql#operationError", "code": f.reason, "message": f.message}}}
	}
}

func page(all []object, q url.Values) object {
	from, _ := strconv.Atoi(q.Get("pageToken"))
	to := min(from+2, len(all))
	out := object{"kind": "sql#list"}
	if to < len(all) {
		out["nextPageToken"] = strconv.Itoa(to)
	}
	if to > from { // Google leaves out an empty list
		out["items"] = all[from:to]
	}
	return out
}

func sorted[T any](m map[string]T) []T {
	var out []T
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, m[k])
	}
	return out
}

func (s *server) handle(r *http.Request, body []byte) (any, *failure) {
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/projects/p/")
	if !ok {
		return nil, missing(r.URL.Path)
	}
	q := r.URL.Query()
	parts := strings.Split(path, "/")
	switch parts[0] {
	case "tiers":
		return object{"items": []any{
			object{"kind": "sql#tier", "tier": "db-f1-micro", "RAM": "643825664", "DiskQuota": "3298534883328", "region": []string{"us-central1", "europe-west1"}},
			object{"kind": "sql#tier", "tier": "db-g1-small", "RAM": "1825361100", "DiskQuota": "3298534883328"},
		}}, nil
	case "operations":
		if len(parts) == 1 {
			var all []object
			for _, op := range slices.Backward(s.operations) {
				if op.instance == q.Get("instance") {
					all = append(all, op.json)
				}
			}
			return page(all, q), nil
		}
		i := slices.IndexFunc(s.operations, func(op *operation) bool { return op.json["name"] == parts[1] })
		if i < 0 {
			return nil, missing("The operation")
		}
		op := s.operations[i]
		if len(parts) == 3 && parts[2] == "cancel" && r.Method == "POST" {
			if kind := op.json["operationType"]; kind != "IMPORT" && kind != "EXPORT" {
				return nil, bad("This operation cannot be cancelled.")
			}
			if op.do != nil {
				op.do = func() *failure { return &failure{0, "CANCELLED", "The operation was cancelled."} }
			}
			return object{}, nil
		}
		if !s.loses(r, body) { // so that a test can count its looks
			s.look(op)
		}
		return op.json, nil
	case "instances":
	default:
		return nil, missing(path)
	}
	if len(parts) == 1 {
		if r.Method == "POST" {
			return s.insert(body)
		}
		var all []object
		for _, x := range sorted(s.instances) {
			if key, value, ok := strings.Cut(q.Get("filter"), ":"); !ok || text(x.json, strings.Split(key, ".")...) == value {
				all = append(all, x.json)
			}
		}
		out := page(all, q)
		if q.Get("pageToken") == "" {
			out["warnings"] = []any{object{"code": "REGION_UNREACHABLE", "message": "The region cannot be reached.", "region": "mars1"}}
		}
		return out, nil
	}
	name := parts[1]
	x := s.instances[name]
	if x == nil {
		return nil, missing("The Cloud SQL instance")
	}
	if len(parts) > 2 {
		switch parts[2] {
		case "databases":
			return s.database(r.Method, name, x, parts[3:], body)
		case "users":
			return s.user(r.Method, name, x, parts[3:], q, body)
		case "backupRuns":
			return s.backup(r.Method, name, x, parts[3:], q, body)
		}
		return s.act(name, x, parts[2], body)
	}
	switch r.Method {
	case "GET":
		return x.json, nil
	case "DELETE":
		if flag(x.json, "settings", "deletionProtectionEnabled") {
			return nil, bad("The instance is protected.")
		}
		if len(body) > 0 {
			return nil, bad("no body is expected")
		}
		return s.begin(name, "DELETE", func() *failure {
			delete(s.instances, name)
			s.replicas()
			return nil
		})
	case "PATCH":
		patch, f := decode(body, &pb.DatabaseInstance{})
		if f != nil {
			return nil, f
		}
		if v := text(patch, "settings", "settingsVersion"); v != "" && v != text(x.json, "settings", "settingsVersion") {
			return nil, &failure{412, "staleData", "The settings were changed meanwhile."}
		}
		next := clone(x.json)
		merge(next, patch)
		if f := valid(next); f != nil {
			return nil, f
		}
		was, _ := strconv.Atoi(text(x.json, "settings", "dataDiskSizeGb"))
		if is, _ := strconv.Atoi(text(next, "settings", "dataDiskSizeGb")); is < was {
			return nil, bad("Disks can only grow.")
		}
		bump(next)
		return s.begin(name, "UPDATE", func() *failure { x.json = next; return nil })
	}
	return nil, &failure{405, "invalid", "bad method"}
}

// replicas makes instances know of their copies.
func (s *server) replicas() {
	for name, x := range s.instances {
		var all []any
		for _, y := range sorted(s.instances) {
			if text(y.json, "masterInstanceName") == "p:"+name {
				all = append(all, y.json["name"])
			}
		}
		delete(x.json, "replicaNames")
		if all != nil {
			x.json["replicaNames"] = all
		}
	}
}

func (s *server) insert(body []byte) (any, *failure) {
	x, f := decode(body, &pb.DatabaseInstance{})
	if f != nil {
		return nil, f
	}
	name := text(x, "name")
	if name == "" {
		return nil, bad("Missing parameter: name.")
	}
	if s.instances[name] != nil {
		return nil, &failure{409, "instanceAlreadyExists", "The Cloud SQL instance already exists."}
	}
	if strings.HasPrefix(text(x, "databaseVersion"), "SQLSERVER_") && text(x, "rootPassword") == "" {
		return nil, bad("A root password is needed.")
	}
	primary := text(x, "masterInstanceName")
	if primary != "" {
		p := s.instances[primary]
		if p == nil {
			return nil, missing("The primary instance")
		}
		if text(p.json, "databaseVersion") != text(x, "databaseVersion") {
			return nil, bad("The version is not that of the primary.")
		}
		x["masterInstanceName"] = "p:" + primary
	}
	s.fresh(name, x)
	if primary != "" {
		x["instanceType"] = "READ_REPLICA_INSTANCE"
	}
	if f := valid(x); f != nil {
		return nil, f
	}
	made := newInstance(x)
	mysql := strings.HasPrefix(text(x, "databaseVersion"), "MYSQL_")
	if mysql {
		made.users["root@%"] = object{"name": "root", "host": "%"}
	} else {
		made.users["postgres@"] = object{"name": "postgres"}
		made.databases["postgres"] = object{"name": "postgres", "charset": "UTF8", "collation": "en_US.UTF8"}
	}
	if text(x, "region") == "nowhere" {
		return s.begin(name, "CREATE", func() *failure {
			return &failure{0, "RESOURCE_EXHAUSTED", "The region does not have enough resources available."}
		})
	}
	s.instances[name] = made
	return s.begin(name, "CREATE", func() *failure { x["state"] = "RUNNABLE"; s.replicas(); return nil })
}

func (s *server) act(name string, x *instance, verb string, body []byte) (any, *failure) {
	none := func() *failure {
		if len(body) > 0 {
			return bad("no body is expected")
		}
		return nil
	}
	copied := func(from map[string]object) map[string]object {
		out := map[string]object{}
		for k, v := range from {
			out[k] = clone(v)
		}
		return out
	}
	switch verb {
	case "restart":
		if f := none(); f != nil {
			return nil, f
		}
		if text(x.json, "settings", "activationPolicy") == "NEVER" {
			return nil, bad("The instance is not running.")
		}
		return s.begin(name, "RESTART", func() *failure { return nil })
	case "promoteReplica":
		if f := none(); f != nil {
			return nil, f
		}
		if text(x.json, "masterInstanceName") == "" {
			return nil, bad("The instance is not a replica.")
		}
		return s.begin(name, "PROMOTE_REPLICA", func() *failure {
			delete(x.json, "masterInstanceName")
			x.json["instanceType"] = "CLOUD_SQL_INSTANCE"
			s.replicas()
			return nil
		})
	case "failover":
		in := &pb.InstancesFailoverRequest{}
		if _, f := decode(body, in); f != nil {
			return nil, f
		}
		if strconv.FormatInt(in.GetFailoverContext().GetSettingsVersion(), 10) != text(x.json, "settings", "settingsVersion") {
			return nil, &failure{412, "staleData", "The settings version does not match."}
		}
		if text(x.json, "settings", "availabilityType") != "REGIONAL" {
			return nil, bad("The instance is not highly available.")
		}
		return s.begin(name, "FAILOVER", func() *failure { return nil })
	case "clone":
		in := &pb.InstancesCloneRequest{}
		if _, f := decode(body, in); f != nil {
			return nil, f
		}
		c := in.GetCloneContext()
		to := c.GetDestinationInstanceName()
		if to == "" {
			return nil, bad("no destination")
		}
		if s.instances[to] != nil {
			return nil, &failure{409, "instanceAlreadyExists", "The Cloud SQL instance already exists."}
		}
		y := clone(x.json)
		if t := c.GetPointInTime(); t != nil {
			if !flag(x.json, "settings", "backupConfiguration", "pointInTimeRecoveryEnabled") {
				return nil, bad("Point in time recovery is not on.")
			}
			// Kept where the test can see it.
			merge(y, object{"settings": object{"userLabels": object{"at": fmt.Sprint(t.AsTime().UnixNano())}}})
		}
		merge(y, object{"name": to, "state": "PENDING_CREATE", "connectionName": "p:" + text(y, "region") + ":" + to})
		made := newInstance(y)
		made.databases, made.users = copied(x.databases), copied(x.users)
		s.instances[to] = made
		return s.begin(to, "CLONE", func() *failure { y["state"] = "RUNNABLE"; return nil })
	case "restoreBackup":
		in := &pb.InstancesRestoreBackupRequest{}
		if _, f := decode(body, in); f != nil {
			return nil, f
		}
		c := in.GetRestoreBackupContext()
		from := s.instances[c.GetInstanceId()]
		if from == nil || c.GetProject() != "p" {
			return nil, missing("The backup's instance")
		}
		held, ok := from.saved[strconv.FormatInt(c.GetBackupRunId(), 10)]
		if !ok {
			return nil, missing("The backup")
		}
		return s.begin(name, "RESTORE_VOLUME", func() *failure { x.databases = copied(held); return nil })
	case "export":
		in := &pb.InstancesExportRequest{}
		all, f := decode(body, in)
		if f != nil {
			return nil, f
		}
		c := in.GetExportContext()
		if !strings.HasPrefix(c.GetUri(), "gs://") || c.GetFileType() == 0 || (c.GetFileType() == pb.SqlFileType_CSV) != (c.GetCsvExportOptions().GetSelectQuery() != "") {
			return nil, bad("bad export")
		}
		return s.begin(name, "EXPORT", func() *failure {
			if strings.HasPrefix(c.GetUri(), "gs://forbidden/") {
				return &failure{0, "ERROR_RDBMS", "The service account cannot write there."}
			}
			s.files[c.GetUri()] = all["exportContext"].(object)
			return nil
		})
	case "import":
		in := &pb.InstancesImportRequest{}
		if _, f := decode(body, in); f != nil {
			return nil, f
		}
		c := in.GetImportContext()
		file := s.files[c.GetUri()]
		if file == nil || file["fileType"] != c.GetFileType().String() || (c.GetFileType() == pb.SqlFileType_CSV) != (c.GetCsvImportOptions().GetTable() != "") {
			return nil, bad("bad import")
		}
		return s.begin(name, "IMPORT", func() *failure {
			// What was asked of both is kept where the test can see it.
			b, _ := json.Marshal(file)
			x.databases["imported"] = object{"name": "imported", "charset": string(b), "collation": fmt.Sprintf("%s/%s/%s/%v", c.GetDatabase(), c.GetImportUser(), c.GetCsvImportOptions().GetTable(), c.GetCsvImportOptions().GetColumns())}
			return nil
		})
	}
	return nil, missing("The method " + verb)
}

func (s *server) database(method, name string, x *instance, rest []string, body []byte) (any, *failure) {
	if len(rest) == 0 {
		if method == "GET" {
			return object{"kind": "sql#databasesList", "items": sorted(x.databases)}, nil
		}
		d, f := decode(body, &pb.Database{})
		if f != nil {
			return nil, f
		}
		key := text(d, "name")
		if x.databases[key] != nil {
			return nil, &failure{400, "invalid", "The database already exists."}
		}
		made := object{"charset": "UTF8", "collation": "en_US.UTF8"}
		merge(made, d)
		return s.begin(name, "CREATE_DATABASE", func() *failure { x.databases[key] = made; return nil })
	}
	d := x.databases[rest[0]]
	if d == nil {
		return nil, missing("The database")
	}
	if method == "GET" {
		return d, nil
	}
	return s.begin(name, "DELETE_DATABASE", func() *failure { delete(x.databases, rest[0]); return nil })
}

func (s *server) user(method, name string, x *instance, rest []string, q url.Values, body []byte) (any, *failure) {
	if len(rest) > 0 {
		return nil, missing("The method")
	}
	key := q.Get("name") + "@" + q.Get("host")
	switch method {
	case "GET":
		return object{"kind": "sql#usersList", "items": sorted(x.users)}, nil
	case "POST":
		u, f := decode(body, &pb.User{})
		if f != nil {
			return nil, f
		}
		key = text(u, "name") + "@" + text(u, "host")
		if password := text(u, "password"); (password == "") != strings.HasPrefix(text(u, "type"), "CLOUD_IAM_") {
			return nil, bad("a built-in user needs a password, and no other")
		}
		delete(u, "password")
		return s.begin(name, "CREATE_USER", func() *failure { x.users[key] = u; return nil })
	case "PUT":
		u, f := decode(body, &pb.User{})
		if f != nil {
			return nil, f
		}
		if x.users[key] == nil {
			return nil, missing("The user")
		}
		if text(u, "name")+"@"+text(u, "host") != key {
			return nil, bad("the body is about another user")
		}
		// Kept where the test can see it.
		password := text(u, "password")
		return s.begin(name, "UPDATE_USER", func() *failure { x.users[key]["databaseRoles"] = []string{"password is " + password}; return nil })
	case "DELETE":
		if x.users[key] == nil {
			return nil, missing("The user")
		}
		return s.begin(name, "DELETE_USER", func() *failure { delete(x.users, key); return nil })
	}
	return nil, &failure{405, "invalid", "bad method"}
}

func (s *server) backup(method, name string, x *instance, rest []string, q url.Values, body []byte) (any, *failure) {
	if len(rest) == 0 {
		if method == "GET" {
			all := slices.Clone(x.backups)
			slices.Reverse(all)
			return page(all, q), nil
		}
		b, f := decode(body, &pb.BackupRun{})
		if f != nil {
			return nil, f
		}
		id := strconv.Itoa(1_700_000_000_000 + s.id())
		merge(b, object{"kind": "sql#backupRun", "id": id, "type": "ON_DEMAND", "status": "SUCCESSFUL", "location": "us", "instance": name, "startTime": time.Unix(1_700_000_000, 0).UTC().Format(time.RFC3339), "endTime": "2023-11-14T22:14:20.123Z"})
		return s.begin(name, "BACKUP_VOLUME", func() *failure {
			if text(b, "description") == "doomed" {
				b["status"], b["error"] = "FAILED", object{"code": "INTERNAL_ERROR", "message": "no luck"}
			}
			x.saved[id] = maps.Clone(x.databases)
			x.backups = append(x.backups, b)
			return nil
		})
	}
	i := slices.IndexFunc(x.backups, func(b object) bool { return b["id"] == rest[0] })
	if i < 0 {
		return nil, missing("The backup")
	}
	if method == "GET" {
		return x.backups[i], nil
	}
	return s.begin(name, "DELETE_BACKUP", func() *failure { x.backups = slices.Delete(x.backups, i, i+1); return nil })
}

// loses says whether the reply to this request will be lost.
func (s *server) loses(r *http.Request, body []byte) bool {
	if r.Method == "GET" {
		return s.calls%4 == 3
	}
	return strings.Contains(string(body), `"name":"lost"`)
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
		json.NewEncoder(w).Encode(object{"error": object{"code": f.code, "message": f.message, "errors": []object{{"reason": f.reason, "message": f.message}}}})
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
	case s.loses(r, body):
		refuse(&failure{502, "", "the reply was lost"})
	default:
		json.NewEncoder(w).Encode(out)
	}
}

func main() {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(lis.Addr())
	log.Fatal(http.Serve(lis, &server{instances: map[string]*instance{}, files: map[string]object{}}))
}
