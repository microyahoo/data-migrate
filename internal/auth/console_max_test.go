package auth

import "testing"

// TestConsoleMaxForNeverZero covers an unwired Guard: reporting 0 would make the
// console render a single option while the server still accepts more.
func TestConsoleMaxForNeverZero(t *testing.T) {
	g := &Guard{} // SetShardLimits never called
	for _, admin := range []bool{false, true} {
		got := g.consoleMaxFor(&User{Username: "u", IsAdmin: admin})
		if got <= 0 {
			t.Fatalf("admin=%v: consoleMaxFor = %d, want a positive limit", admin, got)
		}
	}
}

// TestConsoleMaxForInjected covers the wired cases, including an admin whose
// user limit exceeds the console maximum.
func TestConsoleMaxForInjected(t *testing.T) {
	tests := []struct {
		name    string
		user    int
		console int
		admin   bool
		want    int
	}{
		{name: "non-admin gets the user limit", user: 2, console: 8, want: 2},
		{name: "admin gets the console max", user: 2, console: 8, admin: true, want: 8},
		{name: "admin gets the larger user limit", user: 9, console: 8, admin: true, want: 9},
		{name: "non-admin keeps the user limit above console", user: 9, console: 8, want: 9},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := &Guard{}
			g.SetShardLimits(tc.user, tc.console)
			if got := g.consoleMaxFor(&User{Username: "u", IsAdmin: tc.admin}); got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}
}
