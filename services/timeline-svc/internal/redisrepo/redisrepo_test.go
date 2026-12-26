package redisrepo_test

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/kenny0302/plaza/services/timeline-svc/internal/redisrepo"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/storetest"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

// TestStore runs the shared Store suite against a real Redis. It needs
// TIMELINE_TEST_REDIS_ADDR (host:port) and is skipped without it.
//
// It FLUSHES database 15 of that server before every subtest.
func TestStore(t *testing.T) {
	addr := os.Getenv("TIMELINE_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TIMELINE_TEST_REDIS_ADDR not set: the Redis adapter is not run against Redis")
	}
	rc := redis.NewClient(&redis.Options{Addr: addr, DB: 15})
	t.Cleanup(func() { _ = rc.Close() })
	storetest.Run(t, func(t *testing.T) usecase.Store {
		if err := rc.FlushDB(context.Background()).Err(); err != nil {
			t.Fatalf("flush test database: %v", err)
		}
		return redisrepo.New(rc, storetest.HomeCap)
	})
}

// The tests below need no Redis: a hook answers in its place and records what
// the adapter sent. They pin the commands themselves, because keys, score
// unit and caps describe data that production already holds.

func TestAddSendsTheStoredLayout(t *testing.T) {
	rc, sent := recordingClient(nil)
	repo := redisrepo.New(rc, 1000)

	err := repo.Add(context.Background(), usecase.Entry{PostID: 42, At: 1700000000123},
		usecase.Home(7), usecase.User(8), usecase.Public())
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	want := []string{
		"zadd tl:home:7 1700000000123 42",
		"zremrangebyrank tl:home:7 0 -1001",
		"zadd tl:user:8 1700000000123 42",
		"zremrangebyrank tl:user:8 0 -201",
		"expire tl:user:8 604800",
		"zadd tl:public:local 1700000000123 42",
		"zremrangebyrank tl:public:local 0 -5001",
	}
	if !reflect.DeepEqual(*sent, want) {
		t.Fatalf("commands sent:\n%s\nwant:\n%s", strings.Join(*sent, "\n"), strings.Join(want, "\n"))
	}
}

func TestAddAppliesTheConfiguredHomeCap(t *testing.T) {
	for _, tc := range []struct {
		homeCap int64
		want    string
	}{
		{homeCap: 250, want: "zremrangebyrank tl:home:7 0 -251"},
		{homeCap: 0, want: "zremrangebyrank tl:home:7 0 -1001"}, // unset: the default of 1000
	} {
		rc, sent := recordingClient(nil)
		if err := redisrepo.New(rc, tc.homeCap).Add(context.Background(), usecase.Entry{PostID: 1, At: 1}, usecase.Home(7)); err != nil {
			t.Fatalf("Add: %v", err)
		}
		if got := (*sent)[len(*sent)-1]; got != tc.want {
			t.Errorf("home cap %d: trim sent %q, want %q", tc.homeCap, got, tc.want)
		}
	}
}

func TestAddToNoTimelineSendsNothing(t *testing.T) {
	rc, sent := recordingClient(nil)
	if err := redisrepo.New(rc, 1000).Add(context.Background(), usecase.Entry{PostID: 1, At: 1}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if len(*sent) != 0 {
		t.Fatalf("commands sent: %v, want none", *sent)
	}
}

func TestRangeSendsAnExclusiveUpperBound(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tl     usecase.Timeline
		before usecase.Cursor
		want   string
	}{
		{"from the newest", usecase.Public(), usecase.Newest, "zrevrangebyscore tl:public:local +inf -inf withscores limit 0 51"},
		{"before a cursor", usecase.Home(7), 1700000000123, "zrevrangebyscore tl:home:7 (1700000000123 -inf withscores limit 0 51"},
		{"user timeline", usecase.User(8), 1700000000123, "zrevrangebyscore tl:user:8 (1700000000123 -inf withscores limit 0 51"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc, sent := recordingClient(nil)
			if _, err := redisrepo.New(rc, 1000).Range(context.Background(), tc.tl, tc.before, 51); err != nil {
				t.Fatalf("Range: %v", err)
			}
			if want := []string{tc.want}; !reflect.DeepEqual(*sent, want) {
				t.Fatalf("commands sent: %q, want %q", *sent, want)
			}
		})
	}
}

func TestRangeReturnsMembersWithTheirScores(t *testing.T) {
	rc, _ := recordingClient([]redis.Z{
		{Member: "43", Score: 1700000000456},
		{Member: "not-a-post-id", Score: 1700000000300},
		{Member: "42", Score: 1700000000123},
	})
	got, err := redisrepo.New(rc, 1000).Range(context.Background(), usecase.Public(), usecase.Newest, 10)
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	want := []usecase.Entry{{PostID: 43, At: 1700000000456}, {PostID: 42, At: 1700000000123}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("entries = %v, want %v", got, want)
	}
}

func TestRangeWithoutALimitDoesNotAskRedis(t *testing.T) {
	// A zero Count would make go-redis drop LIMIT and return the whole ZSET.
	rc, sent := recordingClient([]redis.Z{{Member: "1", Score: 1}})
	got, err := redisrepo.New(rc, 1000).Range(context.Background(), usecase.Public(), usecase.Newest, 0)
	if err != nil || len(got) != 0 || len(*sent) != 0 {
		t.Fatalf("Range(limit 0) = %v, %v after sending %v; want nothing sent and nothing returned", got, err, *sent)
	}
}

func TestTheZeroTimelineIsRejectedBeforeAnythingIsSent(t *testing.T) {
	rc, sent := recordingClient(nil)
	repo := redisrepo.New(rc, 1000)
	if err := repo.Add(context.Background(), usecase.Entry{PostID: 1, At: 1}, usecase.Home(7), usecase.Timeline{}); err == nil {
		t.Error("Add to the zero Timeline succeeded")
	}
	if _, err := repo.Range(context.Background(), usecase.Timeline{}, usecase.Newest, 10); err == nil {
		t.Error("Range of the zero Timeline succeeded")
	}
	if len(*sent) != 0 {
		t.Errorf("commands sent: %v, want none", *sent)
	}
}

// recordingClient returns a client that never dials: its hook records every
// command as one line of text and answers ZSET range reads with reply.
func recordingClient(reply []redis.Z) (*redis.Client, *[]string) {
	rc := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	rec := &recorder{reply: reply}
	rc.AddHook(rec)
	return rc, &rec.sent
}

type recorder struct {
	sent  []string
	reply []redis.Z
}

func (r *recorder) record(cmd redis.Cmder) {
	words := make([]string, len(cmd.Args()))
	for i, a := range cmd.Args() {
		if f, ok := a.(float64); ok {
			words[i] = strconv.FormatFloat(f, 'f', -1, 64) // as go-redis writes it on the wire
		} else {
			words[i] = fmt.Sprint(a)
		}
	}
	r.sent = append(r.sent, strings.Join(words, " "))
}

func (r *recorder) DialHook(next redis.DialHook) redis.DialHook { return next }

func (r *recorder) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		r.record(cmd)
		if z, ok := cmd.(*redis.ZSliceCmd); ok {
			z.SetVal(r.reply)
		}
		return nil
	}
}

func (r *recorder) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			r.record(cmd)
		}
		return nil
	}
}
