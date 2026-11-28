# M11: real cluster

Code commit: `cc90751`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs), all nodes on localhost.

## Done-when

| Box | Result |
|---|---|
| `make cluster` then the CLI demo: two concurrent conditional debits, exactly one succeeds | Yes, transcript below. Also `TestConcurrentDebits`: 10 rounds through the client library, exactly one of two succeeds every time |
| End-to-end: 10,000 operations from 8 clients across one leader kill, Porcupine `Ok` | Yes (`TestEndToEndLeaderKill`): the leader's server is killed abruptly a third of the way in (HTTP connections cut, nothing drained) and restarted 2 s later; 0 unknown outcomes |
| Client tests against a fake server: retry reuses (session, seq), hints followed, deadline gives `ErrUnknownOutcome` | Yes, plus backoff bounds and definite answers (`client_test.go`) |
| `go test -race ./...` green, no goroutine leaks on shutdown | Yes; `TestShutdownLeaksNothing` checks the goroutine count returns to its baseline |
| Wire codec round-trips under 60 s of fuzzing | 2,559,515 inputs, no failure |

The condition parser (open question Q3) was kept: 57 table cases, fuzzed 30 s.

## Tests (with -race)

```
--- PASS: TestHTTPContract (0.88s)
--- PASS: TestThrottled (0.73s)
--- PASS: TestConcurrentDebits (0.58s)
--- PASS: TestStatusAndMetrics (0.53s)
--- PASS: TestShutdownLeaksNothing (0.52s)
    e2e_test.go:101: 10007 operations (0 unknown) in 12.96s from 8 clients; leader 2 killed, 3 took over; checker Ok in 768ms
--- PASS: TestEndToEndLeaderKill (14.10s)
--- PASS: TestTransportReconnects (0.05s)
--- PASS: TestTransportDropsWhenFull (0.00s)
--- PASS: TestTransportRejectsOversizedFrames (0.01s)
--- PASS: TestWireRoundTrip (0.00s)
--- PASS: TestWireRejectsDamage (0.00s)
--- PASS: TestFrames (0.00s)
--- PASS: FuzzWire (0.00s)
ok  	github.com/jsm05/quorum/internal/server	18.431s
--- PASS: TestRetryReusesSessionAndSeq (0.30s)
--- PASS: TestFollowsLeaderHint (0.00s)
--- PASS: TestMovesOnAfterTimeout (0.30s)
--- PASS: TestBackoffBounds (0.01s)
--- PASS: TestDeadlineGivesUnknownOutcome (0.20s)
--- PASS: TestDefiniteAnswers (0.00s)
--- PASS: TestParseCondition (0.00s)
--- PASS: FuzzParseCondition (0.00s)
ok  	github.com/jsm05/quorum/client	1.846s
--- PASS: TestCLIGolden (0.02s)
ok  	github.com/jsm05/quorum/cmd/quorumctl	1.030s
```

## CLI demo on `make cluster`

```
$ quorumctl put --key acct#1 --item '{"balance": 100}' --if 'attribute_not_exists(balance)'
OK
(exit 0)

$ # two debits of 80 at the same time
$ quorumctl update --key acct#1 --add balance=-80 --if 'balance >= 80' &   (twice)
first:  ConditionalCheckFailed: the condition did not hold; nothing changed (exit 3) 
second: {"balance":20} (exit 0) 

$ quorumctl get --key acct#1
{"balance":20}

$ quorumctl put --key acct#1 --item '{"balance": 100}' --if 'attribute_not_exists(balance)'   # idempotent create, again
ConditionalCheckFailed: the condition did not hold; nothing changed
(exit 3)

$ quorumctl status
ADDR            ID  ROLE      TERM  LEADER  COMMIT  APPLIED  STATE
127.0.0.1:7001  1   Follower  1     2       9       9        d0887cf1a61e5968
127.0.0.1:7002  2   Leader    1     2       9       9        d0887cf1a61e5968
127.0.0.1:7003  3   Follower  1     2       9       9        d0887cf1a61e5968
$ kill -9 <leader pid>   # node 2
$ quorumctl status
ADDR            ID  ROLE         TERM  LEADER  COMMIT  APPLIED  STATE
127.0.0.1:7001  1   Follower     2     3       10      10       d0887cf1a61e5968
127.0.0.1:7002  -   unreachable  -     -       -       -        -
127.0.0.1:7003  3   Leader       2     3       10      10       d0887cf1a61e5968

$ quorumctl update --key acct#1 --add balance=5
{"balance":25}

$ # restart the killed node; it catches up
$ quorumctl status
ADDR            ID  ROLE      TERM  LEADER  COMMIT  APPLIED  STATE
127.0.0.1:7001  1   Follower  2     3       12      12       e52c70a96df53abd
127.0.0.1:7002  2   Follower  2     3       12      12       e52c70a96df53abd
127.0.0.1:7003  3   Leader    2     3       12      12       e52c70a96df53abd
```
