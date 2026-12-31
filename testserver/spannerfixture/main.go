// Converts the row-assembly acceptance tests in google-cloud-go
// (streaming_read_acceptance_test.json) into JSON with base64 protobuf messages,
// which row_tests.blood can read.
//
// Usage: spannerfixture <streaming_read_acceptance_test.json >streaming_read.json
package main

import (
	"encoding/json"
	"log"
	"os"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func main() {
	var in struct {
		Tests []struct {
			Name   string
			Chunks []string
			Result struct{ Value []json.RawMessage }
		}
	}
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		log.Fatal(err)
	}
	type test struct {
		Name   string   `json:"name"`
		Chunks [][]byte `json:"chunks"`
		Rows   [][]byte `json:"rows"`
	}
	var out struct {
		Tests []test `json:"tests"`
	}
	for _, t := range in.Tests {
		o := test{Name: t.Name}
		add := func(to *[][]byte, m proto.Message, text []byte) {
			if err := protojson.Unmarshal(text, m); err != nil {
				log.Fatalf("%s: %v", t.Name, err)
			}
			raw, err := proto.Marshal(m)
			if err != nil {
				log.Fatal(err)
			}
			*to = append(*to, raw)
		}
		for _, c := range t.Chunks {
			add(&o.Chunks, new(spannerpb.PartialResultSet), []byte(c))
		}
		for _, r := range t.Result.Value {
			add(&o.Rows, new(structpb.ListValue), r)
		}
		out.Tests = append(out.Tests, o)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		log.Fatal(err)
	}
}
