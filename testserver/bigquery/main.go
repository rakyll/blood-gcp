// Bigquery puts a BigQuery emulator behind a proxy that misbehaves on purpose and prints its
// address. Usage: bigquery BACKEND
//
// Every other request is refused for a moment, and the first job started and the first insert lose
// their replies. Queries look unfinished at first, and rows come two at a time. It also adds what
// the emulator leaves out: codes for things that already exist, how many rows a statement changed,
// pages when reading a table, and dropping rows whose insert ID was seen before.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

type proxy struct {
	backend string
	mu      sync.Mutex
	calls   int
	started bool
	asked   map[string]bool // jobs whose results were asked for before
	changed map[string]bool // jobs that change rows
	lost    bool            // whether an insert has lost its reply
	seen    map[string]bool // tables and insert IDs of the rows inserted
}

var typeName = regexp.MustCompile(`"type":"([^"]*)"`)

var types = map[string]bool{"BOOL": true, "INT64": true, "FLOAT64": true, "STRING": true, "BYTES": true, "TIMESTAMP": true, "DATE": true, "DATETIME": true, "TIME": true, "NUMERIC": true, "ARRAY": true, "STRUCT": true, "RECORD": true}

func refuse(w http.ResponseWriter, code int, reason, message string) {
	w.WriteHeader(code)
	fmt.Fprintf(w, `{"error":{"code":%d,"message":%q,"errors":[{"reason":%q,"message":%q}]}}`, code, message, reason, message)
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	p.calls++
	if p.calls%2 == 1 {
		refuse(w, 503, "backendError", "try again")
		return
	}
	// The emulator lets any type pass.
	for _, m := range typeName.FindAllSubmatch(body, -1) {
		if !types[string(m[1])] {
			refuse(w, 400, "invalid", "unknown type "+string(m[1]))
			return
		}
	}
	q := r.URL.Query()
	results := r.Method == "GET" && strings.Contains(r.URL.Path, "/queries/")
	if results || strings.HasSuffix(r.URL.Path, "/data") {
		if q.Get("formatOptions.useInt64Timestamp") != "true" {
			refuse(w, 400, "invalid", "times would lose digits")
			return
		}
		if results && !p.asked[r.URL.Path] {
			p.asked[r.URL.Path] = true
			fmt.Fprint(w, `{"jobComplete":false}`)
			return
		}
		q.Set("maxResults", "2")
	}
	insert := strings.HasSuffix(r.URL.Path, "/insertAll")
	var ids []string
	if insert {
		var sent map[string]json.RawMessage
		var rows, fresh []struct {
			InsertID string          `json:"insertId"`
			JSON     json.RawMessage `json:"json"`
		}
		if json.Unmarshal(body, &sent) != nil || json.Unmarshal(sent["rows"], &rows) != nil {
			refuse(w, 400, "invalid", "no rows")
			return
		}
		for _, row := range rows {
			if row.InsertID == "" {
				refuse(w, 400, "invalid", "no insert ID")
				return
			}
			if id := r.URL.Path + " " + row.InsertID; !p.seen[id] {
				ids, fresh = append(ids, id), append(fresh, row)
			}
		}
		if len(fresh) < len(rows) {
			log.Printf("dropped %d of %d rows sent again", len(rows)-len(fresh), len(rows))
		}
		if len(fresh) == 0 {
			fmt.Fprint(w, "{}")
			return
		}
		sent["rows"], _ = json.Marshal(fresh)
		body, _ = json.Marshal(sent)
	}
	req, err := http.NewRequest(r.Method, p.backend+r.URL.Path+"?"+q.Encode(), bytes.NewReader(body))
	if err != nil {
		log.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		refuse(w, 502, "backendError", err.Error())
		return
	}
	defer resp.Body.Close()
	reply, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		log.Printf("%s %s: %s", r.Method, r.URL.Path, reply)
	}
	if resp.StatusCode >= 400 && bytes.Contains(reply, []byte("already created")) {
		refuse(w, 409, "duplicate", "Already Exists")
		return
	}
	if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/jobs") && !p.started {
		p.started = true
		refuse(w, 502, "", "the reply was lost")
		return
	}
	if insert && resp.StatusCode == 200 && !bytes.Contains(reply, []byte("insertErrors")) {
		for _, id := range ids {
			p.seen[id] = true
		}
		if !p.lost {
			p.lost = true
			refuse(w, 502, "", "the reply was lost")
			return
		}
	}
	if resp.StatusCode == 200 && strings.HasSuffix(r.URL.Path, "/data") {
		if reply, err = page(reply, q.Get("pageToken")); err != nil {
			refuse(w, 400, "invalid", err.Error())
			return
		}
	}
	if resp.StatusCode == 200 && r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/queries") {
		var sent struct {
			Query     string
			RequestID string `json:"requestId"`
		}
		var got struct{ JobReference json.RawMessage }
		var ref struct{ JobID string }
		if json.Unmarshal(body, &sent) != nil || sent.RequestID == "" || json.Unmarshal(reply, &got) != nil || json.Unmarshal(got.JobReference, &ref) != nil {
			refuse(w, 400, "invalid", "no request ID")
			return
		}
		p.changed["/queries/"+ref.JobID] = strings.HasPrefix(sent.Query, "UPDATE")
		fmt.Fprintf(w, `{"jobComplete":false,"jobReference":%s}`, got.JobReference)
		return
	}
	if i := strings.Index(r.URL.Path, "/queries/"); results && i >= 0 && p.changed[r.URL.Path[i:]] {
		reply = bytes.Replace(reply, []byte("{"), []byte(`{"numDmlAffectedRows":"42",`), 1)
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(reply)
}

// page cuts the rows of a whole table down to the two that token asks for.
func page(all []byte, token string) ([]byte, error) {
	var table struct {
		Rows      []json.RawMessage `json:"rows"`
		TotalRows string            `json:"totalRows"`
		PageToken string            `json:"pageToken,omitempty"`
	}
	if err := json.Unmarshal(all, &table); err != nil {
		return nil, err
	}
	from := 0
	if token != "" {
		n, err := strconv.Atoi(strings.TrimPrefix(token, "row-"))
		if err != nil || n > len(table.Rows) {
			return nil, fmt.Errorf("bad page token %q", token)
		}
		from = n
	}
	to := min(from+2, len(table.Rows))
	if to < len(table.Rows) {
		table.PageToken = fmt.Sprintf("row-%d", to)
	}
	table.Rows = table.Rows[from:to]
	return json.Marshal(table)
}

func main() {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(lis.Addr())
	log.Fatal(http.Serve(lis, &proxy{backend: "http://" + os.Args[1], asked: map[string]bool{}, changed: map[string]bool{}, seen: map[string]bool{}}))
}
