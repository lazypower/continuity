package store

import (
	"regexp"
	"testing"
)

func TestHostIDStable(t *testing.T) {
	db, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	first, err := db.HostID()
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(first) {
		t.Errorf("host_id %q is not a lowercase v4 UUID", first)
	}
	again, err := db.HostID()
	if err != nil || again != first {
		t.Errorf("second HostID = %q, %v; want %q", again, err, first)
	}
}
