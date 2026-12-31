// Converts the row-assembly acceptance tests in google-cloud-go
// (bigtable/testdata/read-rows-acceptance-test.json), whose chunks are protobuf text, into JSON
// with base64 protobuf messages, which row_tests.blood can read.
//
// Usage: rowfixture <read-rows-acceptance-test.json >read_rows.json
package main

import (
	"encoding/json"
	"log"
	"os"

	btpb "cloud.google.com/go/bigtable/apiv2/bigtablepb"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

type result struct {
	Key    string `json:"rk"`
	Family string `json:"fm"`
	Column string `json:"qual"`
	Micros int64  `json:"ts"`
	Value  string `json:"value"`
	Label  string `json:"label"`
	Error  bool   `json:"error"`
}

func main() {
	var in struct {
		Tests []struct {
			Name    string
			Chunks  []string
			Results []result
		}
	}
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		log.Fatal(err)
	}
	type test struct {
		Name    string   `json:"name"`
		Reply   []byte   `json:"reply"`
		Results []result `json:"results"`
	}
	var out struct {
		Tests []test `json:"tests"`
	}
	for _, t := range in.Tests {
		var reply btpb.ReadRowsResponse
		for _, c := range t.Chunks {
			chunk := new(btpb.ReadRowsResponse_CellChunk)
			if err := prototext.Unmarshal([]byte(c), chunk); err != nil {
				log.Fatalf("%s: %v", t.Name, err)
			}
			reply.Chunks = append(reply.Chunks, chunk)
		}
		raw, err := proto.Marshal(&reply)
		if err != nil {
			log.Fatal(err)
		}
		if t.Results == nil {
			t.Results = []result{}
		}
		out.Tests = append(out.Tests, test{t.Name, raw, t.Results})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		log.Fatal(err)
	}
}
