package jobs

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/darved2305/Tessera/internal/batch"
)

func document(name string, words int) string {
	return strings.Repeat(name+" ", words)
}

func asked(model, start, question string) batch.Item {
	body, _ := json.Marshal(map[string]any{"model": model, "messages": []any{
		map[string]any{"role": "system", "content": "Answer from the document."},
		map[string]any{"role": "user", "content": start + " QUESTION " + question}}})
	return batch.Item{CustomID: question, Method: "POST", URL: "/v1/chat/completions", Body: body}
}

func TestFamiliesShareALongStart(t *testing.T) {
	long, other := document("report", 400), document("ledger", 400)
	list := []batch.Item{
		asked("m", long, "a"),
		asked("m", other, "b"),
		asked("m", long, "c"),
		asked("m", "short", "d"),
		asked("m", other, "e"),
		asked("m", long, "f"),
		asked("other-model", long, "g"),
		asked("m", "short", "h"),
		{CustomID: "broken", URL: "/v1/chat/completions", Body: json.RawMessage(`{"model":`)},
	}
	got := batch.Families(list, 1024)
	want := []int{0, 1, 0, -1, 1, 0, -1, -1, -1}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if off := batch.Families(list, 0); slices.ContainsFunc(off, func(family int) bool { return family != -1 }) {
		t.Fatalf("grouping is off but got %v", off)
	}
	if one := batch.Families(list[:1], 1024); !slices.Equal(one, []int{-1}) {
		t.Fatalf("a single request got %v", one)
	}
}

func TestFamiliesSurviveAStartLongerThanIsCompared(t *testing.T) {
	huge := document("contract", 20_000)
	got := batch.Families([]batch.Item{asked("m", huge, "a"), asked("m", huge, "b")}, 1024)
	if !slices.Equal(got, []int{0, 0}) {
		t.Fatalf("got %v", got)
	}
}

func familyOf(t *testing.T, s *Store, customID string) sql.NullInt64 {
	t.Helper()
	var family sql.NullInt64
	if err := s.db.QueryRow("SELECT family FROM items WHERE custom_id = ?", customID).Scan(&family); err != nil {
		t.Fatal(err)
	}
	return family
}

func TestGroupedClaimOrder(t *testing.T) {
	s := openStore(t, t.TempDir())
	long, other := document("report", 400), document("ledger", 400)
	list := []batch.Item{asked("m", long, "a1"), asked("m", other, "b1"), asked("m", "x", "solo"), asked("m", long, "a2"), asked("m", other, "b2"), asked("m", long, "a3")}
	if _, _, err := s.Accept(t.Context(), start, "k", sha256.Sum256(nil), start.Add(time.Hour), list, batch.Families(list, 1024)); err != nil {
		t.Fatal(err)
	}
	a, b := familyOf(t, s, "a1"), familyOf(t, s, "b1")
	if !a.Valid || a != familyOf(t, s, "a3") || b != familyOf(t, s, "b2") || a == b || familyOf(t, s, "solo").Valid {
		t.Fatalf("families a %v, b %v, solo %v", a, b, familyOf(t, s, "solo"))
	}
	take := func(prefer preference) string {
		t.Helper()
		next, err := s.claim(t.Context(), start, nil, prefer)
		if err != nil || next == nil {
			t.Fatalf("claimed %v: %v", next, err)
		}
		return next.item.CustomID
	}
	var order []string
	order = append(order, take(preference{}))
	order = append(order, take(preference{busy: []int64{a.Int64}}))
	order = append(order, take(preference{busy: []int64{a.Int64, b.Int64}}))
	order = append(order, take(preference{warm: []int64{b.Int64}, busy: []int64{a.Int64}}))
	order = append(order, take(preference{busy: []int64{a.Int64}}))
	order = append(order, take(preference{warm: []int64{a.Int64}}))
	if want := []string{"a1", "b1", "solo", "b2", "a2", "a3"}; !slices.Equal(order, want) {
		t.Fatalf("claimed %v, want %v", order, want)
	}
}

func TestOverdueRequestGoesFirst(t *testing.T) {
	s := openStore(t, t.TempDir())
	long := document("report", 400)
	list := []batch.Item{asked("m", "x", "old"), asked("m", long, "a1"), asked("m", long, "a2")}
	if _, _, err := s.Accept(t.Context(), start, "k", sha256.Sum256(nil), start.Add(time.Hour), list, batch.Families(list, 1024)); err != nil {
		t.Fatal(err)
	}
	a := familyOf(t, s, "a1")
	head, err := s.head(t.Context(), start, nil)
	if err != nil {
		t.Fatal(err)
	}
	next, _ := s.claim(t.Context(), start, nil, preference{warm: []int64{a.Int64}})
	if next.item.CustomID != "a1" {
		t.Fatalf("a warm family should go before the head, got %s", next.item.CustomID)
	}
	next, _ = s.claim(t.Context(), start, nil, preference{warm: []int64{a.Int64}, overdue: head})
	if next.item.CustomID != "old" {
		t.Fatalf("the overdue head should go first, got %s", next.item.CustomID)
	}
}

func TestOlderSavedBatchesGainFamilies(t *testing.T) {
	directory := t.TempDir()
	s := openStore(t, directory)
	accept(t, s, "old", items("m", 2), start.Add(time.Hour))
	if _, err := s.db.Exec("ALTER TABLE items DROP COLUMN family; PRAGMA user_version = 1"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	reopened := openStore(t, directory)
	var version int
	if err := reopened.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != schemaVersion {
		t.Fatalf("format %d: %v", version, err)
	}
	if family := familyOf(t, reopened, "id-000"); family.Valid {
		t.Fatalf("an older request got family %v", family)
	}
	for i := range 2 {
		if next, err := reopened.claim(t.Context(), start, nil, preference{}); err != nil || next == nil || next.item.CustomID != fmt.Sprintf("id-%03d", i) {
			t.Fatalf("claim %d got %v: %v", i, next, err)
		}
	}
}

func TestPreferenceKeepsOneRequestPerFamilyAndBoundsWaiting(t *testing.T) {
	r := NewRunner(nil, nil, nil, Config{GroupHold: 30 * time.Second, GroupWarm: time.Minute}, slog.New(slog.DiscardHandler))
	now := start
	for family, ago := range map[int64]time.Duration{1: time.Second, 2: 2 * time.Second, 3: 3 * time.Second, 4: 4 * time.Second, 5: 2 * time.Minute} {
		r.groups.answered[family] = now.Add(-ago)
	}
	r.groups.running[2] = 1
	r.groups.running[9] = 1
	r.groups.running[0] = 3
	prefer := r.preference(now, 100, 2)
	slices.Sort(prefer.busy)
	if !slices.Equal(prefer.warm, []int64{1, 3}) || !slices.Equal(prefer.busy, []int64{2, 9}) || prefer.overdue != 0 {
		t.Fatalf("got warm %v, busy %v, overdue %d", prefer.warm, prefer.busy, prefer.overdue)
	}
	if _, kept := r.groups.answered[5]; kept {
		t.Fatal("a family answered two minutes ago still counts as warm")
	}
	if prefer := r.preference(now.Add(29*time.Second), 100, 2); prefer.overdue != 0 {
		t.Fatal("the oldest request was marked overdue too early")
	}
	if prefer := r.preference(now.Add(30*time.Second), 100, 2); prefer.overdue != 100 {
		t.Fatalf("the oldest request was not marked overdue after the hold, got %d", prefer.overdue)
	}
	if prefer := r.preference(now.Add(31*time.Second), 101, 2); prefer.overdue != 0 {
		t.Fatal("a new oldest request inherited the old one's waiting time")
	}
	if prefer := r.preference(now, 0, 0); len(prefer.warm) != 1 {
		t.Fatalf("with no slots reported %d families count as warm, want 1", len(prefer.warm))
	}
}

func TestABusyFamilyWaitsForItsOwnAnswer(t *testing.T) {
	s := openStore(t, t.TempDir())
	long := document("report", 400)
	list := []batch.Item{asked("m", long, "a1"), asked("m", long, "a2"), asked("m", "x", "solo")}
	if _, _, err := s.Accept(t.Context(), start, "k", sha256.Sum256(nil), start.Add(time.Hour), list, batch.Families(list, 1024)); err != nil {
		t.Fatal(err)
	}
	a := familyOf(t, s, "a1")
	if first, _ := s.claim(t.Context(), start, nil, preference{}); first.item.CustomID != "a1" {
		t.Fatalf("got %s first", first.item.CustomID)
	}
	if next, _ := s.claim(t.Context(), start, nil, preference{busy: []int64{a.Int64}}); next.item.CustomID != "solo" {
		t.Fatalf("a request of a family that is still running went before other work: %s", next.item.CustomID)
	}
	if last, _ := s.claim(t.Context(), start, nil, preference{busy: []int64{a.Int64}}); last == nil || last.item.CustomID != "a2" {
		t.Fatalf("an idle slot was left idle instead of taking a2: %v", last)
	}
}

func TestAFreedSlotGoesToItsOwnFamily(t *testing.T) {
	s := openStore(t, t.TempDir())
	first, second := document("report", 400), document("ledger", 400)
	list := []batch.Item{asked("m", first, "a1"), asked("m", second, "b1"), asked("m", second, "b2"), asked("m", "x", "solo"), asked("m", first, "a2")}
	if _, _, err := s.Accept(t.Context(), start, "k", sha256.Sum256(nil), start.Add(time.Hour), list, batch.Families(list, 1024)); err != nil {
		t.Fatal(err)
	}
	a, b := familyOf(t, s, "a1"), familyOf(t, s, "b1")
	for _, step := range []struct {
		prefer preference
		want   string
	}{
		{preference{}, "a1"},
		{preference{busy: []int64{a.Int64}}, "b1"},
		{preference{freed: a.Int64, busy: []int64{a.Int64, b.Int64}, warm: []int64{b.Int64}}, "a2"},
		{preference{freed: a.Int64, busy: []int64{b.Int64}}, "solo"},
	} {
		next, err := s.claim(t.Context(), start, nil, step.prefer)
		if err != nil || next == nil || next.item.CustomID != step.want {
			t.Fatalf("with %+v got %v, want %s: %v", step.prefer, next, step.want, err)
		}
	}
}
