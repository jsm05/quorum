// Command quorumctl talks to a Quorum cluster.
//
//	quorumctl [--addrs a,b,c] [--timeout 10s] <command> [flags]
//
//	status
//	put    --key K --item '{"balance": 100}' [--if COND]
//	get    --key K
//	update --key K [--set a=JSON]... [--add a=N]... [--remove a]... [--if COND]
//	delete --key K [--if COND]
//
// COND is a DynamoDB-style condition, e.g. 'attribute_not_exists(balance)'
// or 'balance >= 80 AND NOT frozen = true'.
//
// Exit status: 0 done, 1 error, 2 usage, 3 condition failed, 4 outcome
// unknown (the write may or may not have been applied).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/jsm05/quorum/client"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

const (
	exitOK        = 0
	exitErr       = 1
	exitUsage     = 2
	exitCondition = 3
	exitUnknown   = 4
)

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

const usage = `usage: quorumctl [--addrs a,b,c] [--timeout 10s] <command> [flags]
commands: status, put, get, update, delete`

func run(args []string, stdout, stderr io.Writer) int {
	global := flag.NewFlagSet("quorumctl", flag.ContinueOnError)
	global.SetOutput(stderr)
	addrs := global.String("addrs", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "node HTTP addresses")
	timeout := global.Duration("timeout", 10*time.Second, "deadline for one command, retries included")
	if err := global.Parse(args); err != nil {
		return exitUsage
	}
	if global.NArg() == 0 {
		fmt.Fprintln(stderr, usage)
		return exitUsage
	}
	nodes := strings.Split(*addrs, ",")
	c := client.New(nodes, client.Options{Deadline: *timeout})
	ctx := context.Background()
	cmd, rest := global.Arg(0), global.Args()[1:]

	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	key := fs.String("key", "", "item key")
	itemJSON := fs.String("item", "", `item as JSON, e.g. '{"balance": 100, "name": "a", "vip": true}'`)
	cond := fs.String("if", "", "condition, e.g. 'balance >= 80'")
	var sets, adds, removes listFlag
	fs.Var(&sets, "set", "attr=JSON value (repeatable)")
	fs.Var(&adds, "add", "attr=integer delta (repeatable)")
	fs.Var(&removes, "remove", "attribute to remove (repeatable)")
	if err := fs.Parse(rest); err != nil {
		return exitUsage
	}
	usageErr := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "quorumctl %s: %s\n", cmd, fmt.Sprintf(format, a...))
		return exitUsage
	}

	if cmd == "status" {
		return status(ctx, c, nodes, stdout)
	}
	if cmd != "put" && cmd != "get" && cmd != "update" && cmd != "delete" {
		fmt.Fprintf(stderr, "quorumctl: unknown command %q\n%s\n", cmd, usage)
		return exitUsage
	}
	if *key == "" {
		return usageErr("--key is required")
	}
	var condTree *client.Cond
	if *cond != "" {
		var err error
		if condTree, err = client.ParseCondition(*cond); err != nil {
			return usageErr("%v", err)
		}
	}
	if cmd == "get" {
		item, found, err := c.Get(ctx, *key)
		if err != nil {
			return fail(stderr, err)
		}
		if !found {
			fmt.Fprintln(stdout, "not found")
			return exitOK
		}
		fmt.Fprintln(stdout, plain(item))
		return exitOK
	}

	// Validate everything before touching the cluster.
	var item client.Item
	var u client.Update
	switch cmd {
	case "put":
		var err error
		if item, err = parseItem(*itemJSON); err != nil {
			return usageErr("--item: %v", err)
		}
	case "update":
		u.Remove = removes
		for _, kv := range sets {
			a, js, ok := strings.Cut(kv, "=")
			if !ok {
				return usageErr("--set %q: want attr=JSON", kv)
			}
			v, err := parseValue(json.RawMessage(js))
			if err != nil {
				return usageErr("--set %s: %v", a, err)
			}
			if u.Set == nil {
				u.Set = map[string]client.AttrValue{}
			}
			u.Set[a] = v
		}
		for _, kv := range adds {
			a, num, ok := strings.Cut(kv, "=")
			n, err := strconv.ParseInt(num, 10, 64)
			if !ok || err != nil {
				return usageErr("--add %q: want attr=integer", kv)
			}
			if u.Add == nil {
				u.Add = map[string]client.AttrValue{}
			}
			u.Add[a] = client.N(n)
		}
		if u.Set == nil && u.Add == nil && u.Remove == nil {
			return usageErr("give at least one of --set, --add, --remove")
		}
	}

	s, err := c.NewSession(ctx)
	if err != nil {
		return fail(stderr, err)
	}
	switch cmd {
	case "put":
		if err := s.Put(ctx, *key, item, condTree); err != nil {
			return fail(stderr, err)
		}
		fmt.Fprintln(stdout, "OK")
	case "delete":
		if err := s.Delete(ctx, *key, condTree); err != nil {
			return fail(stderr, err)
		}
		fmt.Fprintln(stdout, "OK")
	case "update":
		item, err := s.Update(ctx, *key, u, condTree)
		if err != nil {
			return fail(stderr, err)
		}
		fmt.Fprintln(stdout, plain(item))
	}
	return exitOK
}

func fail(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, client.ErrConditionFailed):
		fmt.Fprintln(stderr, "ConditionalCheckFailed: the condition did not hold; nothing changed")
		return exitCondition
	case errors.Is(err, client.ErrUnknownOutcome):
		fmt.Fprintln(stderr, "UnknownOutcome: no definite answer before the deadline; the write may or may not have been applied")
		return exitUnknown
	}
	fmt.Fprintln(stderr, "error:", err)
	return exitErr
}

func status(ctx context.Context, c *client.Client, nodes []string, stdout io.Writer) int {
	w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ADDR\tID\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tSTATE")
	code := exitOK
	for _, a := range nodes {
		st, err := c.StatusWithHash(ctx, a)
		if err != nil {
			fmt.Fprintf(w, "%s\t-\tunreachable\t-\t-\t-\t-\t-\n", a)
			code = exitErr
			continue
		}
		lead := "-"
		if st.Leader >= 0 {
			lead = strconv.Itoa(st.Leader)
		}
		fmt.Fprintf(w, "%s\t%d\t%s\t%d\t%s\t%d\t%d\t%s\n", a, st.ID, st.Role, st.Term, lead, st.Commit, st.Applied, st.StateHash)
	}
	w.Flush()
	return code
}

// parseItem reads a plain JSON object: integers become N, strings S,
// booleans BOOL.
func parseItem(s string) (client.Item, error) {
	if s == "" {
		return nil, errors.New("required")
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return nil, err
	}
	item := client.Item{}
	for a, r := range raw {
		v, err := parseValue(r)
		if err != nil {
			return nil, fmt.Errorf("%s: %v", a, err)
		}
		item[a] = v
	}
	return item, nil
}

func parseValue(r json.RawMessage) (client.AttrValue, error) {
	dec := json.NewDecoder(bytes.NewReader(r))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return client.AttrValue{}, err
	}
	switch x := v.(type) {
	case string:
		return client.S(x), nil
	case bool:
		return client.Bool(x), nil
	case json.Number:
		n, err := strconv.ParseInt(string(x), 10, 64)
		if err != nil {
			return client.AttrValue{}, fmt.Errorf("%s is not a 64-bit integer (no floats: money is in minor units)", x)
		}
		return client.N(n), nil
	}
	return client.AttrValue{}, fmt.Errorf("want a string, integer or boolean, got %s", r)
}

// plain renders an item as a plain JSON object with sorted keys.
func plain(it client.Item) string {
	m := map[string]any{}
	for a, v := range it {
		switch {
		case v.S != nil:
			m[a] = *v.S
		case v.N != nil:
			m[a] = json.Number(*v.N)
		case v.BOOL != nil:
			m[a] = *v.BOOL
		}
	}
	b, _ := json.Marshal(m)
	return string(b)
}
