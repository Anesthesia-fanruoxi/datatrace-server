package main

import "testing"

func TestTimeFilter(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
		ok   bool
	}{
		{"5m", "_time:5m", true},
		{"24h", "_time:24h", true},
		{"2026-12-31", "_time:2026-12-31", true},
		{"", "", false},
		{"yesterday", "", false},
	} {
		got, err := timeFilter(tc.in)
		if (err == nil) != tc.ok || got != tc.want {
			t.Fatalf("timeFilter(%q) = %q, %v; want %q, ok=%v", tc.in, got, err, tc.want, tc.ok)
		}
	}
}

func TestParseOptions(t *testing.T) {
	pos, o, err := parseOptions([]string{"abc", "--since=1h", "--json", "--limit", "10", "--table", "db.t"})
	if err != nil {
		t.Fatal(err)
	}
	if len(pos) != 1 || pos[0] != "abc" || o.since != "1h" || !o.json || o.limit != 10 || o.table != "db.t" {
		t.Fatalf("unexpected parse result: %#v %#v", pos, o)
	}
}

func TestEscapeLogsQL(t *testing.T) {
	if got := escapeLogsQL(`a"b\c`); got != `a\"b\\c` {
		t.Fatalf("escapeLogsQL = %q", got)
	}
}
