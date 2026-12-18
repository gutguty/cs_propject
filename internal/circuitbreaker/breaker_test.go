package circuitbreaker

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestOpensAfterThreeConsecutiveFailures(t *testing.T) {
	cb, err := New(Config{
		FailureThreshold:    3,
		SuccessThreshold:    2,
		HalfOpenMaxRequests: 3,
		Timeout:             time.Minute,
	})
	if err != nil {
		t.Fatalf("Создание Circuit Breaker с допустимой конфигурацией: ожидается отсутствие ошибки, получена ошибка %v", err)
	}

	for i, want := range []State{Closed, Closed, Open} {
		permit, ok := cb.Allow()
		if !ok {
			t.Fatalf("Запрос №%d до достижения порога отказов: должен быть разрешён, фактически отклонён", i+1)
		}

		if !cb.Start(permit) {
			t.Fatalf("Запрос №%d должен начаться, фактически отклонён", i+1)
		}
		cb.Complete(permit, false)

		if got := cb.State(); got != want {
			t.Fatalf("После ошибочного запроса №%d: ожидаемое состояние — %v, фактическое — %v", i+1, want, got)
		}
	}

	if _, ok := cb.Allow(); ok {
		t.Fatal("Запрос в состоянии Open: должен быть отклонён, фактически разрешён")
	}
}

func TestSuccessResetsConsecutiveFailures(t *testing.T) {
	cb := newTestBreaker(t)
	assertState(t, cb, Closed)
	for _, success := range []bool{false, false, true, false, false} {
		cb.Complete(requirePermit(t, cb), success)
		assertState(t, cb, Closed)
	}
	cb.Complete(requirePermit(t, cb), false)
	assertState(t, cb, Open)
}

func TestRecoveryAtTimeoutBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)

		time.Sleep(time.Minute - time.Nanosecond)
		assertRejected(t, cb)
		assertState(t, cb, Open)

		time.Sleep(time.Nanosecond)
		probe := requirePermit(t, cb)
		assertState(t, cb, HalfOpen)
		cb.Complete(probe, true)
		assertState(t, cb, HalfOpen)
		cb.Complete(requirePermit(t, cb), true)
		assertState(t, cb, Closed)
		requirePermit(t, cb)
	})
}

func TestHalfOpenFailureRestartsTimeoutAndDiscardsOldResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)
		time.Sleep(time.Minute)
		failed := requirePermit(t, cb)
		old := requirePermit(t, cb)
		time.Sleep(10 * time.Second)
		cb.Complete(failed, false)
		assertState(t, cb, Open)

		time.Sleep(time.Minute - time.Nanosecond)
		assertRejected(t, cb)
		time.Sleep(time.Nanosecond)
		probe := requirePermit(t, cb)
		cb.Complete(old, true)
		cb.Complete(probe, true)
		assertState(t, cb, HalfOpen)
		cb.Complete(requirePermit(t, cb), true)
		assertState(t, cb, Closed)
	})
}

func TestHalfOpenBudgetIsTotalForThePeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)
		time.Sleep(time.Minute)

		cb.Complete(requirePermit(t, cb), true)
		second := requirePermit(t, cb)
		third := requirePermit(t, cb)
		assertRejected(t, cb)
		assertState(t, cb, HalfOpen)
		cb.Complete(second, true)
		cb.Complete(third, false)
		assertState(t, cb, Closed)
	})
}

func TestConcurrentHalfOpenBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)
		time.Sleep(time.Minute)

		start := make(chan struct{})
		permits := make(chan Permit, 32)
		var workers sync.WaitGroup
		for range cap(permits) {
			workers.Go(func() {
				<-start
				if permit, ok := cb.Allow(); ok {
					permits <- permit
				}
				cb.State()
			})
		}
		close(start)
		workers.Wait()
		if got := len(permits); got != 3 {
			t.Fatalf("При параллельных запросах в Half-Open ожидаемое количество разрешённых запросов — 3, фактическое — %d", got)
		}
		close(permits)
		var started []Permit
		for permit := range permits {
			if !cb.Start(permit) {
				t.Fatal("Разрешённый запрос должен начаться, фактически отклонён")
			}
			started = append(started, permit)
		}
		for _, permit := range started {
			workers.Go(func() {
				cb.Complete(permit, true)
			})
		}
		workers.Wait()
		assertState(t, cb, Closed)
	})
}

func TestConcurrentFailuresInClosed(t *testing.T) {
	cb := newTestBreaker(t)
	first, second, third := requirePermit(t, cb), requirePermit(t, cb), requirePermit(t, cb)

	runConcurrently(
		func() { cb.Complete(first, false) },
		func() { cb.Complete(second, false) },
	)
	assertState(t, cb, Closed)

	cb.Complete(third, false)
	assertState(t, cb, Open)
	assertRejected(t, cb)
}

func TestConcurrentSuccessAndFailureInHalfOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)
		time.Sleep(time.Minute)
		success := requirePermit(t, cb)
		failure := requirePermit(t, cb)
		stale := requirePermit(t, cb)

		runConcurrently(
			func() { cb.Complete(success, true) },
			func() { cb.Complete(failure, false) },
		)
		assertState(t, cb, Open)
		assertRejected(t, cb)

		time.Sleep(time.Minute)
		current := requirePermit(t, cb)
		runConcurrently(
			func() { cb.Complete(stale, true) },
			func() { cb.Complete(current, true) },
		)
		assertState(t, cb, HalfOpen)
		cb.Complete(requirePermit(t, cb), true)
		assertState(t, cb, Closed)
	})
}

func TestRepeatedReopeningAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)

		for cycle := 1; cycle <= 3; cycle++ {
			for failure := 1; failure <= 3; failure++ {
				cb.Complete(requirePermit(t, cb), false)
				if failure < 3 {
					assertState(t, cb, Closed)
				}
			}
			assertState(t, cb, Open)
			assertRejected(t, cb)

			time.Sleep(time.Minute)
			first := requirePermit(t, cb)
			second := requirePermit(t, cb)
			third := requirePermit(t, cb)
			assertState(t, cb, HalfOpen)
			cb.Complete(first, true)
			assertRejected(t, cb)
			cb.Complete(second, false)
			assertState(t, cb, Open)
			cb.Complete(third, true)
			assertRejected(t, cb)

			time.Sleep(time.Minute)
			first = requirePermit(t, cb)
			second = requirePermit(t, cb)
			third = requirePermit(t, cb)
			assertRejected(t, cb)
			cb.Complete(first, true)
			assertState(t, cb, HalfOpen)
			cb.Complete(second, true)
			assertState(t, cb, Closed)
			cb.Complete(third, true)
		}
	})
}

func TestCancelReturnsOneHalfOpenReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)
		time.Sleep(time.Minute)
		cancelled := reservePermit(t, cb)
		reservePermit(t, cb)
		reservePermit(t, cb)
		assertRejected(t, cb)

		runConcurrently(
			func() { cb.Cancel(cancelled) },
			func() { cb.Cancel(cancelled) },
		)
		if cb.Start(cancelled) {
			t.Fatal("Отменённый запрос должен быть отклонён, фактически разрешён")
		}
		reservePermit(t, cb)
		assertRejected(t, cb)
		assertState(t, cb, HalfOpen)
	})
}

func TestOldReservationCannotStartOrReturnNewGenerationBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)
		time.Sleep(time.Minute)
		queued := reservePermit(t, cb)
		cb.Complete(requirePermit(t, cb), false)
		assertState(t, cb, Open)
		if cb.Start(queued) {
			t.Fatal("Запрос из очереди в состоянии Open должен быть отклонён, фактически разрешён")
		}

		time.Sleep(time.Minute)
		for range 3 {
			reservePermit(t, cb)
		}
		if cb.Start(queued) {
			t.Fatal("Запрос предыдущего поколения должен быть отклонён, фактически разрешён")
		}
		cb.Cancel(queued)
		assertRejected(t, cb)
	})
}

func TestStartedRequestCannotBeCancelledOrCompletedTwice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		trip(t, cb)
		time.Sleep(time.Minute)
		first := requirePermit(t, cb)
		second := requirePermit(t, cb)
		requirePermit(t, cb)

		runConcurrently(
			func() { cb.Cancel(first) },
			func() { cb.Complete(first, true) },
			func() { cb.Complete(first, true) },
		)
		assertState(t, cb, HalfOpen)
		assertRejected(t, cb)
		cb.Complete(second, true)
		assertState(t, cb, Closed)
	})
}

func TestSnapshotTracksStateDurationsAndFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTestBreaker(t)
		assertSnapshot := func(want Snapshot) {
			t.Helper()
			if got := cb.Snapshot(); got != want {
				t.Fatalf("Ожидаемый снимок — %+v, фактический — %+v", want, got)
			}
		}
		time.Sleep(2 * time.Second)
		cb.Complete(requirePermit(t, cb), false)
		cb.Complete(requirePermit(t, cb), true)
		assertSnapshot(Snapshot{State: Closed, Failures: 1, ClosedFor: 2 * time.Second})
		trip(t, cb)
		time.Sleep(time.Minute)
		assertSnapshot(Snapshot{State: Open, Failures: 4, Openings: 1, ClosedFor: 2 * time.Second, OpenFor: time.Minute})
		failed, stale := requirePermit(t, cb), requirePermit(t, cb)
		time.Sleep(3 * time.Second)
		cb.Complete(failed, false)
		cb.Complete(stale, false)
		assertRejected(t, cb)
		assertSnapshot(Snapshot{State: Open, Failures: 1, Openings: 2, ClosedFor: 2 * time.Second, OpenFor: time.Minute, HalfOpenFor: 3 * time.Second})
		time.Sleep(time.Minute)
		first := requirePermit(t, cb)
		assertSnapshot(Snapshot{State: HalfOpen, Openings: 2, ClosedFor: 2 * time.Second, OpenFor: 2 * time.Minute, HalfOpenFor: 3 * time.Second})
		cb.Complete(first, true)
		cb.Complete(requirePermit(t, cb), true)
		time.Sleep(time.Second)
		assertSnapshot(Snapshot{State: Closed, Openings: 2, ClosedFor: 3 * time.Second, OpenFor: 2 * time.Minute, HalfOpenFor: 3 * time.Second})
	})
}

func runConcurrently(operations ...func()) {
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, operation := range operations {
		workers.Go(func() {
			<-start
			operation()
		})
	}
	close(start)
	workers.Wait()
}

func newTestBreaker(t *testing.T) *Breaker {
	t.Helper()
	cb, err := New(Config{
		FailureThreshold:    3,
		SuccessThreshold:    2,
		HalfOpenMaxRequests: 3,
		Timeout:             time.Minute,
	})
	if err != nil {
		t.Fatalf("Создание Circuit Breaker с допустимой конфигурацией: ожидается отсутствие ошибки, получена ошибка %v", err)
	}
	return cb
}

func trip(t *testing.T, cb *Breaker) {
	t.Helper()
	for range 3 {
		cb.Complete(requirePermit(t, cb), false)
	}
	assertState(t, cb, Open)
}

func requirePermit(t *testing.T, cb *Breaker) Permit {
	t.Helper()
	permit := reservePermit(t, cb)
	if !cb.Start(permit) {
		t.Fatal("Разрешённый запрос должен начаться, фактически отклонён")
	}
	return permit
}

func reservePermit(t *testing.T, cb *Breaker) Permit {
	t.Helper()
	permit, ok := cb.Allow()
	if !ok {
		t.Fatal("Запрос должен быть разрешён, фактически отклонён")
	}
	return permit
}

func assertRejected(t *testing.T, cb *Breaker) {
	t.Helper()
	if _, ok := cb.Allow(); ok {
		t.Fatal("Запрос должен быть отклонён, фактически разрешён")
	}
}

func assertState(t *testing.T, cb *Breaker, want State) {
	t.Helper()
	if got := cb.State(); got != want {
		t.Fatalf("Ожидаемое состояние — %v, фактическое — %v", want, got)
	}
}

func TestValidatesHalfOpenThresholds(t *testing.T) {
	cfg := Config{
		FailureThreshold:    3,
		SuccessThreshold:    3,
		HalfOpenMaxRequests: 3,
		Timeout:             time.Minute,
	}

	if _, err := New(cfg); err != nil {
		t.Fatalf("Порог успешных запросов может быть равен лимиту запросов в Half-Open: ожидается отсутствие ошибки, получена ошибка %v", err)
	}

	cfg.SuccessThreshold = 4
	if _, err := New(cfg); err == nil {
		t.Fatal("Порог успешных запросов выше лимита запросов в Half-Open: ожидается ошибка конфигурации, ошибка не получена")
	}
}
