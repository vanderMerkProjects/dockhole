package pihole

import (
	"slices"
	"testing"
)

func TestNames(t *testing.T) {
	cases := []struct {
		e    Entry
		want []string
	}{
		{Entry{Hosts, "192.0.2.1  A.example.com b.example.com."}, []string{"a.example.com", "b.example.com"}},
		{Entry{Hosts, "192.0.2.1"}, nil},
		{Entry{CNAMEs, "app.example.com,target.example.com"}, []string{"app.example.com"}},
		{Entry{CNAMEs, "a.example.com,b.example.com,target.example.com,300"}, []string{"a.example.com", "b.example.com"}},
		{Entry{CNAMEs, "app.example.com,target.example.com,300"}, []string{"app.example.com"}},
	}
	for _, tc := range cases {
		if got := tc.e.Names(); !slices.Equal(got, tc.want) {
			t.Errorf("%q.Names() = %q, want %q", tc.e.Raw, got, tc.want)
		}
	}
}

func TestWithout(t *testing.T) {
	cases := []struct {
		e      Entry
		name   string
		want   string
		wantOK bool
	}{
		{Entry{Hosts, "192.0.2.1 a.example.com b.example.com"}, "a.example.com", "192.0.2.1 b.example.com", true},
		{Entry{Hosts, "192.0.2.1 a.example.com"}, "a.example.com", "", false},
		{Entry{CNAMEs, "a.example.com,b.example.com,t.example.com,300"}, "a.example.com", "b.example.com,t.example.com,300", true},
		{Entry{CNAMEs, "a.example.com,t.example.com"}, "a.example.com", "", false},
	}
	for _, tc := range cases {
		got, ok := tc.e.Without(tc.name)
		if ok != tc.wantOK || got.Raw != tc.want {
			t.Errorf("%q.Without(%q) = %q, %v", tc.e.Raw, tc.name, got.Raw, ok)
		}
	}
}

func TestRecordsFindByKey(t *testing.T) {
	r := NewRecords([]string{"192.0.2.1   App.example.com"}, []string{"Www.example.com,app.example.com"})
	got, ok := r.Find(HostEntry("192.0.2.1", "app.example.com"))
	if !ok || got.Raw != "192.0.2.1   App.example.com" {
		t.Fatalf("Find = %q, %v; want the stored spelling", got.Raw, ok)
	}
	if len(r.Touching("app.example.com")) != 1 {
		t.Fatal("a CNAME target does not count as a name the entry answers for")
	}
	r.Remove(CNAMEEntry("www.example.com", "app.example.com"))
	if len(r.Touching("www.example.com")) != 0 {
		t.Fatal("Remove must match by key")
	}
}
