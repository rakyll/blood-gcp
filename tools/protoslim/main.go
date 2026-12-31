// Protoslim cuts a protobuf FileDescriptorSet down to the messages that chosen gRPC methods and
// types use, and drops all options and extensions. Blood's generator, bproto, accepts neither
// the extensions Google's API definitions use nor, comfortably, their full size.
//
// Usage: protoslim in.binpb out.binpb name...
//
// Packages are renamed from google.* to googleapis.*, because Blood only lets a package that others
// depend on declare names that start with its own. The names given here are the original ones.
//
// Each name is a full method name (google.bigtable.v2.Bigtable.ReadRows) or message name. A message
// name can be followed by the only fields to keep: google.cloud.memorystore.v1.Backup:name,state.
package main

import (
	"log"
	"os"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

type message struct {
	desc *descriptorpb.DescriptorProto
	file string
}

func main() {
	log.SetFlags(0)
	if len(os.Args) < 4 {
		log.Fatal("usage: protoslim in.binpb out.binpb name...")
	}
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(raw, &set); err != nil {
		log.Fatal(err)
	}

	messages := map[string]message{}
	methods := map[string]*descriptorpb.MethodDescriptorProto{}
	fileOf := map[string]string{} // every message and enum
	var index func(prefix, file string, m *descriptorpb.DescriptorProto)
	index = func(prefix, file string, m *descriptorpb.DescriptorProto) {
		name := prefix + m.GetName()
		messages[name] = message{m, file}
		fileOf[name] = file
		for _, e := range m.EnumType {
			fileOf[name+"."+e.GetName()] = file
		}
		for _, n := range m.NestedType {
			index(name+".", file, n)
		}
	}
	for _, f := range set.File {
		prefix := f.GetPackage() + "."
		for _, m := range f.MessageType {
			index(prefix, f.GetName(), m)
		}
		for _, e := range f.EnumType {
			fileOf[prefix+e.GetName()] = f.GetName()
		}
		for _, s := range f.Service {
			for _, m := range s.Method {
				methods[prefix+s.GetName()+"."+m.GetName()] = m
			}
		}
	}

	var names []string
	for _, arg := range os.Args[3:] {
		name, fields, some := strings.Cut(arg, ":")
		if !some {
			names = append(names, name)
			continue
		}
		m, ok := messages[name]
		if !ok {
			log.Fatalf("no such message: %s", name)
		}
		keepFields(name, m.desc, strings.Split(fields, ","))
	}

	// Follow references from the chosen names.
	used := map[string]bool{}
	var visit func(name string)
	visit = func(name string) {
		name = strings.TrimPrefix(name, ".")
		if used[name] {
			return
		}
		if _, ok := fileOf[name]; !ok {
			log.Fatalf("no such method, message or enum: %s", name)
		}
		used[name] = true
		if m, ok := messages[name]; ok {
			for _, f := range m.desc.Field {
				if f.TypeName != nil {
					visit(f.GetTypeName())
				}
			}
		}
	}
	for _, name := range names {
		if m, ok := methods[name]; ok {
			visit(m.GetInputType())
			visit(m.GetOutputType())
		} else {
			visit(name)
		}
	}
	// A nested type needs the messages around it, which bring no fields of their own along
	// unless they are used too.
	shell := map[string]bool{}
	for name := range used {
		for i := strings.LastIndex(name, "."); i > 0; i = strings.LastIndex(name[:i], ".") {
			if _, ok := messages[name[:i]]; ok && !used[name[:i]] {
				shell[name[:i]] = true
			}
		}
	}

	var prune func(prefix string, list []*descriptorpb.DescriptorProto, imports map[string]bool) []*descriptorpb.DescriptorProto
	pruneEnums := func(prefix string, list []*descriptorpb.EnumDescriptorProto) (out []*descriptorpb.EnumDescriptorProto) {
		for _, e := range list {
			if used[prefix+e.GetName()] {
				e.Options = nil
				for _, v := range e.Value {
					v.Options = nil
				}
				out = append(out, e)
			}
		}
		return out
	}
	prune = func(prefix string, list []*descriptorpb.DescriptorProto, imports map[string]bool) (out []*descriptorpb.DescriptorProto) {
		for _, m := range list {
			name := prefix + m.GetName()
			if !used[name] && !shell[name] {
				continue
			}
			if shell[name] {
				m.Field, m.OneofDecl = nil, nil
			}
			m.Extension = nil
			if !m.GetOptions().GetMapEntry() {
				m.Options = nil
			}
			for _, o := range m.OneofDecl {
				o.Options = nil
			}
			for _, f := range m.Field {
				f.Options = nil
				if f.TypeName != nil {
					imports[fileOf[strings.TrimPrefix(f.GetTypeName(), ".")]] = true
				}
			}
			m.NestedType = prune(name+".", m.NestedType, imports)
			m.EnumType = pruneEnums(name+".", m.EnumType)
			out = append(out, m)
		}
		return out
	}
	var out descriptorpb.FileDescriptorSet
	for _, f := range set.File {
		imports := map[string]bool{}
		prefix := f.GetPackage() + "."
		f.MessageType = prune(prefix, f.MessageType, imports)
		f.EnumType = pruneEnums(prefix, f.EnumType)
		if len(f.MessageType)+len(f.EnumType) == 0 {
			continue
		}
		f.Service, f.Extension, f.Options, f.SourceCodeInfo = nil, nil, nil, nil
		f.PublicDependency, f.WeakDependency = nil, nil
		var deps []string
		for _, d := range f.Dependency {
			if imports[d] {
				deps = append(deps, d)
			}
		}
		f.Dependency = deps
		out.File = append(out.File, f)
	}
	for _, f := range out.File {
		f.Package = proto.String(rename(f.GetPackage()))
		for _, m := range f.MessageType {
			renameTypes(m)
		}
	}
	raw, err = proto.MarshalOptions{Deterministic: true}.Marshal(&out)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(os.Args[2], raw, 0o644); err != nil {
		log.Fatal(err)
	}
}

// keepFields removes the other fields of m, and the oneofs that are left empty.
func keepFields(name string, m *descriptorpb.DescriptorProto, fields []string) {
	keep := map[string]bool{}
	for _, f := range fields {
		keep[f] = true
	}
	var kept []*descriptorpb.FieldDescriptorProto
	var oneofs []*descriptorpb.OneofDescriptorProto
	moved := map[int32]int32{}
	for _, f := range m.Field {
		if !keep[f.GetName()] {
			continue
		}
		delete(keep, f.GetName())
		if f.OneofIndex != nil {
			old := f.GetOneofIndex()
			if _, ok := moved[old]; !ok {
				moved[old] = int32(len(oneofs))
				oneofs = append(oneofs, m.OneofDecl[old])
			}
			f.OneofIndex = proto.Int32(moved[old])
		}
		kept = append(kept, f)
	}
	for f := range keep {
		log.Fatalf("%s has no field %s", name, f)
	}
	m.Field, m.OneofDecl = kept, oneofs
}

func rename(name string) string {
	if rest, ok := strings.CutPrefix(name, "google."); ok {
		return "googleapis." + rest
	}
	return name
}

func renameTypes(m *descriptorpb.DescriptorProto) {
	for _, f := range m.Field {
		if f.TypeName != nil {
			f.TypeName = proto.String("." + rename(strings.TrimPrefix(f.GetTypeName(), ".")))
		}
	}
	for _, n := range m.NestedType {
		renameTypes(n)
	}
}
