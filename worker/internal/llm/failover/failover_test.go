package failover

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/breaker"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// sleep advances the clock instead of waiting, and records the waits.
func (c *clock) sleep(waits *[]time.Duration) func(context.Context, time.Duration) error {
	return func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		*waits = append(*waits, d)
		c.advance(d)
		return nil
	}
}

// stub answers from a script: each call takes the next error (nil = success);
// the last entry repeats.
type stub struct {
	name   string
	mu     sync.Mutex
	script []error
	calls  int
}

func (s *stub) Name() string { return s.name }

func (s *stub) next() (llm.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	err := s.script[min(s.calls, len(s.script))-1]
	call := llm.Call{Purpose: llm.PurposeLesson, Provider: s.name, Model: s.name + "-m", Outcome: llm.OutcomeOK}
	if err != nil {
		var e *llm.Error
		if errors.As(err, &e) {
			cp := *e
			cp.Call = call
			cp.Call.Outcome = e.Outcome
			return llm.Result{}, &cp
		}
		return llm.Result{}, err
	}
	return llm.Result{Raw: []byte(`{"by":"` + s.name + `"}`), Call: call}, nil
}

func (s *stub) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *stub) GenerateOutline(context.Context, llm.OutlineRequest) (llm.Result, error) {
	return s.next()
}
func (s *stub) GenerateLesson(context.Context, llm.LessonRequest) (llm.Result, error) {
	return s.next()
}
func (s *stub) Repair(context.Context, llm.RepairRequest) (llm.Result, error) { return s.next() }

var (
	outage   = &llm.Error{Outcome: llm.OutcomeError, Retryable: true, Msg: "503"}
	rejected = &llm.Error{Outcome: llm.OutcomeError, Retryable: false, Msg: "401 bad key"}
	safety   = &llm.Error{Outcome: llm.OutcomeSafety, Msg: "blocked"}
)

// is reports whether err is the scripted error want (the chain returns copies).
func is(err error, want *llm.Error) bool {
	e, ok := llm.AsError(err)
	return ok && e.Msg == want.Msg && e.Outcome == want.Outcome
}

func quota(after time.Duration) *llm.Error {
	return &llm.Error{Outcome: llm.OutcomeRateLimited, Quota: true, RetryAfter: after, Msg: "daily quota"}
}

type failovers struct {
	mu  sync.Mutex
	got []string
}

func (f *failovers) Failover(from, to, reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, from+">"+to+":"+reason)
}

type fixture struct {
	chain     *Chain
	primary   *stub
	secondary *stub
	clock     *clock
	waits     *[]time.Duration
	failovers *failovers
	breakers  []*breaker.Breaker
}

func newFixture(t *testing.T, primary, secondary []error) *fixture {
	t.Helper()
	c := &clock{t: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)}
	f := &fixture{
		primary: &stub{name: "gemini", script: primary}, secondary: &stub{name: "groq", script: secondary},
		clock: c, waits: &[]time.Duration{}, failovers: &failovers{},
	}
	var members []Member
	for _, p := range []*stub{f.primary, f.secondary} {
		b := breaker.New(breaker.Config{Name: p.name, Failures: 3, OpenFor: 30 * time.Second, Now: c.now})
		f.breakers = append(f.breakers, b)
		members = append(members, Member{Label: p.name, Provider: p, Breaker: b})
	}
	chain, err := New(members, WithMetrics(f.failovers), WithClock(c.now, c.sleep(f.waits)))
	if err != nil {
		t.Fatal(err)
	}
	f.chain = chain
	return f
}

func (f *fixture) lesson(t *testing.T) (llm.Result, error) {
	t.Helper()
	return f.chain.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
}

func servedBy(t *testing.T, res llm.Result, err error, want string) {
	t.Helper()
	if err != nil {
		t.Fatalf("want served by %s, got error %v", want, err)
	}
	if res.Call.Provider != want {
		t.Fatalf("served by %s, want %s", res.Call.Provider, want)
	}
}

func TestAHealthyPrimaryServesEverything(t *testing.T) {
	f := newFixture(t, []error{nil}, []error{nil})
	for range 5 {
		res, err := f.lesson(t)
		servedBy(t, res, err, "gemini")
	}
	if f.secondary.count() != 0 || len(f.failovers.got) != 0 {
		t.Fatalf("secondary called %d times, failovers %v", f.secondary.count(), f.failovers.got)
	}
	if f.chain.Name() != "gemini>groq" {
		t.Fatalf("name %q", f.chain.Name())
	}
}

func TestRepeatedFailuresOpenTheBreakerAndTrafficFailsOver(t *testing.T) {
	f := newFixture(t, []error{outage}, []error{nil})
	// Below the threshold, a failure goes back to the caller's retry loop.
	for i := range 3 {
		if _, err := f.lesson(t); !is(err, outage) {
			t.Fatalf("call %d: want the outage back, got %v", i+1, err)
		}
	}
	if f.breakers[0].State() != breaker.Open {
		t.Fatalf("primary breaker %v after 3 failures, want open", f.breakers[0].State())
	}
	for range 4 {
		res, err := f.lesson(t)
		servedBy(t, res, err, "groq")
	}
	if f.primary.count() != 3 {
		t.Fatalf("primary called %d times while open, want 3 (none after it opened)", f.primary.count())
	}
	if len(f.failovers.got) != 4 || f.failovers.got[0] != "gemini>groq:circuit_open" {
		t.Fatalf("failovers %v", f.failovers.got)
	}
}

func TestTheHalfOpenProbeTakesThePrimaryBackWhenItRecovers(t *testing.T) {
	f := newFixture(t, []error{outage, outage, outage, nil}, []error{nil})
	for range 3 {
		_, _ = f.lesson(t)
	}
	f.clock.advance(30 * time.Second)
	res, err := f.lesson(t) // the probe
	servedBy(t, res, err, "gemini")
	if f.breakers[0].State() != breaker.Closed {
		t.Fatalf("primary breaker %v after a good probe, want closed", f.breakers[0].State())
	}
	res, err = f.lesson(t)
	servedBy(t, res, err, "gemini")
}

func TestWhileTheProbeIsInFlightOtherCallsGoToTheSecondary(t *testing.T) {
	f := newFixture(t, []error{outage, outage, outage, nil}, []error{nil})
	for range 3 {
		_, _ = f.lesson(t)
	}
	f.clock.advance(30 * time.Second)
	if ok, _ := f.breakers[0].Allow(); !ok { // someone else's probe
		t.Fatal("probe not allowed")
	}
	res, err := f.lesson(t)
	servedBy(t, res, err, "groq")
	f.breakers[0].Release()
}

func TestQuotaExhaustionFailsOverWithinTheSameCall(t *testing.T) {
	f := newFixture(t, []error{quota(6 * time.Hour), nil}, []error{nil})
	res, err := f.lesson(t)
	servedBy(t, res, err, "groq")
	if len(res.Earlier) != 1 || res.Earlier[0].Provider != "gemini" || res.Earlier[0].Outcome != llm.OutcomeRateLimited {
		t.Fatalf("the primary's refused call is not in usage: %+v", res.Earlier)
	}
	if f.failovers.got[0] != "gemini>groq:quota" {
		t.Fatalf("failovers %v", f.failovers.got)
	}
	// Held open until the quota resets, then the primary is probed again.
	f.clock.advance(5 * time.Hour)
	res, err = f.lesson(t)
	servedBy(t, res, err, "groq")
	f.clock.advance(time.Hour)
	res, err = f.lesson(t)
	servedBy(t, res, err, "gemini")
}

func TestARejectedRequestMovesOnToTheNextProvider(t *testing.T) {
	f := newFixture(t, []error{rejected}, []error{nil})
	res, err := f.lesson(t)
	servedBy(t, res, err, "groq")
	if f.failovers.got[0] != "gemini>groq:rejected" || len(res.Earlier) != 1 {
		t.Fatalf("failovers %v earlier %v", f.failovers.got, res.Earlier)
	}
	// The last provider's rejection goes back to the caller.
	f = newFixture(t, []error{rejected}, []error{rejected})
	if _, err := f.lesson(t); !is(err, rejected) {
		t.Fatalf("got %v", err)
	}
}

func TestASafetyBlockDoesNotCountAgainstTheProvider(t *testing.T) {
	f := newFixture(t, []error{safety}, []error{nil})
	for range 5 {
		if _, err := f.lesson(t); !is(err, safety) {
			t.Fatalf("got %v", err)
		}
	}
	if f.breakers[0].State() != breaker.Closed || f.secondary.count() != 0 {
		t.Fatalf("breaker %v, secondary calls %d", f.breakers[0].State(), f.secondary.count())
	}
}

func TestWhenEveryBreakerIsOpenTheCallWaitsForTheFirstToReopen(t *testing.T) {
	f := newFixture(t, []error{nil}, []error{nil})
	f.breakers[0].Trip(f.clock.now().Add(20 * time.Second))
	f.breakers[1].Trip(f.clock.now().Add(10 * time.Second))
	res, err := f.lesson(t)
	servedBy(t, res, err, "groq")
	if len(*f.waits) != 1 || (*f.waits)[0] != 10*time.Second {
		t.Fatalf("waits %v, want one wait of 10s", *f.waits)
	}
}

func TestWhenNoProviderReopensBeforeTheDeadlineTheCallFailsAtOnce(t *testing.T) {
	f := newFixture(t, []error{nil}, []error{nil})
	f.breakers[0].Trip(f.clock.now().Add(6 * time.Hour))
	f.breakers[1].Trip(f.clock.now().Add(5 * time.Hour))
	ctx, cancel := context.WithDeadline(context.Background(), f.clock.now().Add(2*time.Minute))
	defer cancel()
	_, err := f.chain.GenerateLesson(ctx, llm.LessonRequest{})
	e, ok := llm.AsError(err)
	if !ok || !e.Quota || e.Retryable || len(*f.waits) != 0 {
		t.Fatalf("got %+v after waits %v", err, *f.waits)
	}
}

func TestACancelledWaitReturnsTheContextError(t *testing.T) {
	f := newFixture(t, []error{nil}, []error{nil})
	f.breakers[0].Trip(f.clock.now().Add(time.Hour))
	f.breakers[1].Trip(f.clock.now().Add(time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := f.chain.GenerateLesson(ctx, llm.LessonRequest{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestARetryTriesAProviderThatHasNotFailedFirst(t *testing.T) {
	f := newFixture(t, []error{outage}, []error{nil})
	if _, err := f.lesson(t); !is(err, outage) { // try 1: the primary, which fails
		t.Fatalf("got %v", err)
	}
	res, err := f.chain.GenerateLesson(context.Background(), llm.LessonRequest{Attempt: llm.Attempt{Try: 2}})
	servedBy(t, res, err, "groq")
	if f.failovers.got[0] != "gemini>groq:retry_after_failure" {
		t.Fatalf("failovers %v", f.failovers.got)
	}
	// A first try still starts at the primary while its breaker is closed.
	if _, err := f.lesson(t); !is(err, outage) || f.primary.count() != 2 {
		t.Fatalf("first try: %v, primary calls %d", err, f.primary.count())
	}
	// A repair inside a retry follows the same order.
	res, err = f.chain.Repair(context.Background(), llm.RepairRequest{Lesson: &llm.LessonRequest{Attempt: llm.Attempt{Try: 2}}})
	servedBy(t, res, err, "groq")
}

func TestARetryKeepsTheOrderWhenEveryProviderIsFailing(t *testing.T) {
	f := newFixture(t, []error{outage, nil}, []error{outage, nil})
	_, _ = f.lesson(t)
	f.breakers[1].Failure()
	res, err := f.chain.GenerateLesson(context.Background(), llm.LessonRequest{Attempt: llm.Attempt{Try: 2}})
	servedBy(t, res, err, "gemini")
}

func TestNewNeedsAProvider(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("empty chain accepted")
	}
}

func TestConcurrentCallsDuringAnOutage(t *testing.T) {
	f := newFixture(t, []error{outage}, []error{nil})
	var wg sync.WaitGroup
	var mu sync.Mutex
	served := map[string]int{}
	for i := range 40 {
		wg.Go(func() {
			res, err := f.chain.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: fmt.Sprint(i)})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				served[res.Call.Provider]++
			} else {
				served["error"]++
			}
		})
	}
	wg.Wait()
	// Calls that raced past the breaker before it opened fail; the rest fail over.
	if served["gemini"] != 0 || served["groq"] < 40-f.primary.count() {
		t.Fatalf("served %v, primary called %d times", served, f.primary.count())
	}
}
