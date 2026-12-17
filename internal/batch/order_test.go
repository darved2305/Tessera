package batch

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func asking(t *testing.T, questions ...string) []Item {
	t.Helper()
	var text strings.Builder
	for i, question := range questions {
		document, asked, _ := strings.Cut(question, ":")
		body, _ := json.Marshal(map[string]any{"model": "m", "messages": []any{
			map[string]any{"role": "user", "content": strings.Repeat(document+" ", 1500) + "\nQuestion: " + asked},
		}})
		fmt.Fprintf(&text, `{"custom_id":"%s-%d","method":"POST","url":"/v1/chat/completions","body":%s}`+"\n", document, i, body)
	}
	read, err := Read(strings.NewReader(text.String()))
	if err != nil {
		t.Fatal(err)
	}
	return read
}

func ids(list []Item) []string {
	var names []string
	for _, item := range list {
		names = append(names, item.CustomID)
	}
	return names
}

func TestWithoutGroupingRequestsGoInFileOrder(t *testing.T) {
	list := asking(t, "a:1", "b:1", "a:2", "b:2", "c:1")
	o := newSendOrder(list, 0)
	var got []string
	for {
		item, found := o.next()
		if !found {
			break
		}
		got = append(got, item.CustomID)
		o.done(item)
	}
	if !slices.Equal(got, ids(list)) {
		t.Fatalf("got %v", got)
	}
}

func TestAFamilyRunsOneAtATimeAndKeepsItsSlot(t *testing.T) {
	o := newSendOrder(asking(t, "a:1", "b:1", "a:2", "c:1", "a:3", "b:2"), 1024)
	first, _ := o.next()
	second, _ := o.next()
	if first.CustomID != "a-0" || second.CustomID != "b-1" {
		t.Fatalf("started %s and %s, want the first request of a and of b", first.CustomID, second.CustomID)
	}
	o.done(first)
	if next, _ := o.next(); next.CustomID != "a-2" {
		t.Fatalf("the slot a freed went to %s, want a's next request", next.CustomID)
	}
	if next, _ := o.next(); next.CustomID != "c-3" {
		t.Fatalf("a new slot went to %s, want the unstarted family c", next.CustomID)
	}
	o.done(second)
	if next, _ := o.next(); next.CustomID != "b-5" {
		t.Fatalf("the slot b freed went to %s", next.CustomID)
	}
	if next, _ := o.next(); next.CustomID != "a-4" {
		t.Fatalf("an idle slot went to %s, want the family with requests left", next.CustomID)
	}
	if _, found := o.next(); found {
		t.Fatal("a request was handed out twice")
	}
}

func TestUnsentRequestsAreAllReturnedOnce(t *testing.T) {
	list := asking(t, "a:1", "a:2", "b:1", "c:1")
	o := newSendOrder(list, 1024)
	sent, _ := o.next()
	left := ids(o.rest())
	if len(left) != 3 || slices.Contains(left, sent.CustomID) || len(o.rest()) != 0 {
		t.Fatalf("sent %s, left %v", sent.CustomID, left)
	}
	if _, found := o.next(); found {
		t.Fatal("a request was handed out after the rest were returned")
	}
}

func TestGroupedBatchNeverRunsAFamilyTwiceWhileOthersWait(t *testing.T) {
	var questions []string
	for document := range 6 {
		for asked := range 4 {
			questions = append(questions, fmt.Sprintf("d%d:%d", document, asked))
		}
	}
	list := asking(t, questions...)
	var (
		mu       sync.Mutex
		running  = map[string]int{}
		started  = map[string]bool{}
		finished = map[string]int{}
		problems []string
	)
	server := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct{ Content string } `json:"messages"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		document, _, _ := strings.Cut(body.Messages[0].Content, " ")
		mu.Lock()
		running[document]++
		if document == "d5" && !started["d5"] && finished["d0"] < 4 {
			problems = append(problems, "the last family started before the first one had finished its questions")
		}
		started[document] = true
		if running[document] > 1 && len(started) < 6 {
			problems = append(problems, document+" ran twice while families were still waiting to start")
		}
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		running[document]--
		finished[document]++
		mu.Unlock()
		w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	})
	got := run(t, server, Config{Concurrency: 3, MinShared: 1024}, list)
	for _, item := range list {
		if len(got[item.CustomID]) != 1 || !got[item.CustomID][0].Succeeded() {
			t.Fatalf("%s: %+v", item.CustomID, got[item.CustomID])
		}
	}
	if len(problems) > 0 {
		t.Fatal(problems)
	}
}

func TestSpareSlotsHelpTheFamilyWithMostLeft(t *testing.T) {
	o := newSendOrder(asking(t, "a:1", "a:2", "b:1", "b:2", "b:3", "b:4"), 1024)
	o.next()
	o.next()
	if next, _ := o.next(); !strings.HasPrefix(next.CustomID, "b-") {
		t.Fatalf("a spare slot went to %s, want family b with three questions left", next.CustomID)
	}
}

func TestTheLatestFreedFamilyGoesFirst(t *testing.T) {
	o := newSendOrder(asking(t, "a:1", "b:1", "a:2", "b:2", "c:1"), 1024)
	a, _ := o.next()
	b, _ := o.next()
	o.done(a)
	o.done(b)
	if next, _ := o.next(); next.CustomID != "b-3" {
		t.Fatalf("got %s, want b, whose document is the freshest in its slot", next.CustomID)
	}
}

func TestUnrelatedRequestsAreNotAFamily(t *testing.T) {
	o := newSendOrder(asking(t, "x:1", "y:1", "a:1", "a:2"), 1024)
	first, _ := o.next()
	second, _ := o.next()
	if first.CustomID != "x-0" || second.CustomID != "y-1" {
		t.Fatalf("got %s and %s, want the two unrelated requests side by side", first.CustomID, second.CustomID)
	}
}

func TestBatchStopsGrowingOnceRequestsQueue(t *testing.T) {
	for limit, mostPeak := range map[time.Duration]int64{5 * time.Millisecond: 6, 0: 1000} {
		slots := make(chan struct{}, 3)
		var inFlight, peak, arrivals atomic.Int64
		server := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			now := inFlight.Add(1)
			defer inFlight.Add(-1)
			for seen := peak.Load(); arrivals.Add(1) > 150 && now > seen && !peak.CompareAndSwap(seen, now); seen = peak.Load() {
			}
			arrived := time.Now()
			slots <- struct{}{}
			waited := time.Since(arrived)
			time.Sleep(10 * time.Millisecond)
			<-slots
			w.Header().Set("Tessera-Queued-Ms", fmt.Sprint(waited.Milliseconds()))
			w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
		})
		got := run(t, server, Config{QueueLimit: limit}, items(t, 300))
		if len(got) != 300 {
			t.Fatalf("limit %v: %d of 300 answered", limit, len(got))
		}
		if limit > 0 && peak.Load() > mostPeak {
			t.Fatalf("with a %v queue limit, %d requests were in flight for 3 slots in the second half", limit, peak.Load())
		}
		if limit == 0 && peak.Load() < 20 {
			t.Fatalf("without a queue limit the batch stayed at %d in flight, the old behaviour grows", peak.Load())
		}
		t.Logf("queue limit %v: at most %d in flight for 3 slots in the second half", limit, peak.Load())
	}
}
