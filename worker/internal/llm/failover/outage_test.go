package failover_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/generate"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/breaker"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/failover"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/fake"
)

type served struct {
	mu    sync.Mutex
	by    map[string]int
	trips []string
}

func (s *served) Repair(string, bool)  {}
func (s *served) Retry(string, string) {}
func (s *served) Served(_, provider, model string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.by[provider+"/"+model]++
}

// A provider outage, driven by the fake's failure rate: the primary fails
// every call. A course's worth of lessons, generated in parallel as the
// consumer does, must all succeed, served by the secondary once the primary's
// breaker has opened, with no lesson spending more than one retry on it.
func TestAPrimaryOutageIsCarriedByTheSecondary(t *testing.T) {
	for _, tc := range []struct {
		name        string
		primaryRate float64
	}{{"total outage", 1}, {"flapping primary", 0.7}} {
		t.Run(tc.name, func(t *testing.T) {
			set, err := contracts.Load("../../../../contracts")
			if err != nil {
				t.Fatal(err)
			}
			s := &served{by: map[string]int{}}
			var members []failover.Member
			for i, rate := range []float64{tc.primaryRate, 0} {
				label := fmt.Sprintf("fake-%d", i+1)
				members = append(members, failover.Member{
					Label:    label,
					Provider: fake.New(fake.Config{Seed: uint64(i + 1), FailureRate: rate, InvalidJSONRate: 0.2, Model: label}),
					Breaker: breaker.New(breaker.Config{
						Name: label, Failures: 3, OpenFor: time.Hour,
						OnTransition: func(name string, _, to breaker.State, reason string) {
							s.mu.Lock()
							defer s.mu.Unlock()
							s.trips = append(s.trips, name+":"+to.String()+":"+reason)
						},
					}),
				})
			}
			chain, err := failover.New(members)
			if err != nil {
				t.Fatal(err)
			}
			svc := generate.New(chain, set, generate.WithMetrics(s),
				generate.WithRetry(generate.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}))

			const lessons = 30
			var wg sync.WaitGroup
			failures := make(chan error, lessons)
			for i := range lessons {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					_, usage, err := svc.Lesson(ctx, llm.LessonRequest{
						LessonID: fmt.Sprintf("lesson-%d", i), PromptVersion: 1, CourseTitle: "Kafka",
						ModuleTitle: "Basics", ModuleObjectives: []string{"o"}, LessonTitle: fmt.Sprintf("Lesson %d", i),
						Attempt: llm.Attempt{Delivery: 1},
					})
					if err != nil {
						failures <- fmt.Errorf("lesson %d: %w (calls %+v)", i, err, usage.Calls)
					}
				})
			}
			wg.Wait()
			close(failures)
			for err := range failures {
				t.Error(err)
			}
			if s.by["fake/fake-2"] == 0 || s.by["fake/fake-2"]+s.by["fake/fake-1"] != lessons {
				t.Fatalf("served %v, want all %d lessons, the secondary among them", s.by, lessons)
			}
			if tc.primaryRate == 1 && s.by["fake/fake-1"] != 0 {
				t.Fatalf("a primary that fails every call served %d lessons", s.by["fake/fake-1"])
			}
			if len(s.trips) == 0 || s.trips[0] != "fake-1:open:failures" {
				t.Fatalf("breaker transitions %v, want the primary opened on failures", s.trips)
			}
		})
	}
}

// Regression (found by chaos/provider-outage.sh): a lone task, such as a
// course's outline, must fail over even though its own failures are too few
// to open the breaker (BREAKER_FAILURES 5 > MAX_ATTEMPTS 3).
func TestALoneOutlineFailsOverBeforeTheBreakerOpens(t *testing.T) {
	set, err := contracts.Load("../../../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	var members []failover.Member
	for i, rate := range []float64{1, 0} {
		label := fmt.Sprintf("fake-%d", i+1)
		members = append(members, failover.Member{
			Label:    label,
			Provider: fake.New(fake.Config{Seed: 1, FailureRate: rate, Model: label}),
			Breaker:  breaker.New(breaker.Config{Name: label, Failures: 5, OpenFor: time.Hour}),
		})
	}
	chain, err := failover.New(members)
	if err != nil {
		t.Fatal(err)
	}
	svc := generate.New(chain, set, generate.WithRetry(generate.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}))
	_, usage, err := svc.Outline(context.Background(), generate.Request{
		Topic: "Kafka", TopicNorm: "kafka", PromptVersion: 1, Delivery: 1,
		Constraints: llm.Constraints{Modules: llm.Range{Min: 3, Max: 6}, LessonsPerModule: llm.Range{Min: 3, Max: 5}},
	})
	if err != nil {
		t.Fatalf("outline failed: %v", err)
	}
	var got []string
	for _, c := range usage.Calls {
		got = append(got, c.Model+":"+string(c.Outcome))
	}
	if fmt.Sprint(got) != "[fake-1:ERROR fake-2:OK]" {
		t.Fatalf("calls %v, want one failure on the primary, then the secondary on the retry", got)
	}
}
