package scheduler

// The two methods below exist only for tests in other packages that need to
// observe a dispatch request without running a dispatcher. They CONSUME the
// buffered wake, so calling either from production code would swallow a real
// dispatch request.
//
// Test-only. Do not call from non-test code.

// WakeProbe reports whether a dispatch wake is buffered, consuming it.
//
// Test-only: it removes the signal it observes.
func (s *Scheduler) WakeProbe() bool {
	select {
	case <-s.wake:
		return true
	default:
		return false
	}
}

// DrainWake discards any buffered wake so a test starts from a known state.
//
// Test-only: it removes signals a real dispatcher would have acted on.
func (s *Scheduler) DrainWake() {
	for {
		select {
		case <-s.wake:
		default:
			return
		}
	}
}
