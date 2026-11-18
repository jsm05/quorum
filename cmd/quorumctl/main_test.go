package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/jsm05/quorum/internal/api"
)

var spaces = regexp.MustCompile(` +`)

var update = flag.Bool("update", false, "rewrite the golden files")

// fakeCluster answers like a one-node cluster holding acct#1 with balance
// 100, and records the requests it got.
func fakeCluster(t *testing.T) (*httptest.Server, *[]string) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		b, _ := json.Marshal(body)
		got = append(got, r.URL.Path+" "+string(b))
		reply := func(code int, resp any) {
			w.WriteHeader(code)
			json.NewEncoder(w).Encode(resp)
		}
		switch r.URL.Path {
		case "/status":
			reply(200, api.Status{ID: 1, Role: "Leader", Term: 3, Leader: 1, Commit: 42, Applied: 42, StateHash: "00000000deadbeef"})
		case "/v1/RegisterSession":
			reply(200, api.Response{Session: 7})
		case "/v1/GetItem":
			if body["Key"] == "acct#1" {
				reply(200, api.Response{Found: true, Item: api.Item{"balance": api.N(100), "owner": api.S("ann"), "vip": api.Bool(true)}})
			} else {
				reply(200, api.Response{})
			}
		case "/v1/PutItem", "/v1/DeleteItem":
			if body["Condition"] != nil {
				reply(409, api.Response{Error: api.ErrCondition})
			} else {
				reply(200, api.Response{})
			}
		case "/v1/UpdateItem":
			reply(200, api.Response{Item: api.Item{"balance": api.N(20)}})
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &got
}

// T11.11: each command's output, exit status and the requests it sent
// match the golden files in testdata/.
func TestCLIGolden(t *testing.T) {
	srv, got := fakeCluster(t)
	addr := strings.TrimPrefix(srv.URL, "http://")
	cases := []struct {
		name string
		args []string
	}{
		{"status", []string{"status"}},
		{"get", []string{"get", "--key", "acct#1"}},
		{"get-missing", []string{"get", "--key", "nope"}},
		{"put", []string{"put", "--key", "acct#1", "--item", `{"balance": 100, "owner": "ann", "vip": true}`}},
		{"put-condition-failed", []string{"put", "--key", "acct#1", "--item", `{"balance": 100}`, "--if", "attribute_not_exists(balance)"}},
		{"update", []string{"update", "--key", "acct#1", "--add", "balance=-80", "--set", `note="rent"`, "--remove", "tmp", "--if", "balance >= 80"}},
		{"delete", []string{"delete", "--key", "acct#1"}},
		{"usage-no-key", []string{"get"}},
		{"usage-bad-condition", []string{"put", "--key", "a", "--item", `{"x": 1}`, "--if", "balance >="}},
		{"usage-float", []string{"put", "--key", "a", "--item", `{"x": 1.5}`}},
		{"usage-unknown-command", []string{"frobnicate"}},
	}
	for _, tc := range cases {
		*got = nil
		var stdout, stderr bytes.Buffer
		code := run(append([]string{"--addrs", addr, "--timeout", "2s"}, tc.args...), &stdout, &stderr)
		out := fmt.Sprintf("$ quorumctl %s\nexit %d\n--- stdout\n%s--- stderr\n%s--- requests\n%s\n",
			strings.Join(tc.args, " "), code, stdout.String(), stderr.String(), strings.Join(*got, "\n"))
		// The fake server's port changes every run; so does the column
		// width it causes.
		out = strings.ReplaceAll(out, addr, "ADDR")
		out = spaces.ReplaceAllString(out, " ")
		path := filepath.Join("testdata", tc.name+".golden")
		if *update {
			os.MkdirAll("testdata", 0o755)
			if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s: %v (run with -update)", tc.name, err)
		}
		if out != string(want) {
			t.Fatalf("%s: output differs from %s:\n%s\nwant:\n%s", tc.name, path, out, want)
		}
	}
}
