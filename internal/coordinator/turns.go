package coordinator

import (
	"slices"
	"strings"
	"sync"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/prefix"
)

const (
	MostKeptTurns = 4096
	rereadSlack   = 8
)

type turn struct {
	at           time.Time
	digest       string
	api          tesserav1.API
	key          prefix.Key
	parts        []prefix.Part
	worker       workerID
	session      sessionID
	conversation uint64
	number       uint32
	queued       time.Duration
	finished     *tesserav1.Finished
	reread       reread
}

type reread struct {
	tokens int
	ms     float64
	cause  tesserav1.Cause
	fields []string
}

type turnKey struct {
	digest string
	api    tesserav1.API
	key    prefix.Key
}

type turns struct {
	mu            sync.Mutex
	limit         int
	kept          []*turn
	byKey         map[turnKey]*turn
	conversations uint64
}

func newTurns(limit int) *turns {
	return &turns{limit: limit, byKey: make(map[turnKey]*turn)}
}

func (t *turn) lookup() turnKey { return turnKey{t.digest, t.api, t.key} }

func (t *turns) find(s shape) *turn {
	if t.limit == 0 || len(s.prefixes) == 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, boundary := range slices.Backward(s.prefixes) {
		if known := t.byKey[turnKey{s.digest, s.api, boundary.Key}]; known != nil {
			return known
		}
	}
	wanted, wantedBytes := make(map[uint64]struct{}), 0
	for _, part := range s.parts {
		if spoken(part) {
			wanted[part.Mark] = struct{}{}
			wantedBytes += part.Bytes
		}
	}
	var best *turn
	most := 0
	for _, known := range slices.Backward(t.kept) {
		if known.digest != s.digest || known.api != s.api {
			continue
		}
		shared, total := 0, 0
		for _, part := range known.parts {
			if !spoken(part) {
				continue
			}
			total += part.Bytes
			if _, found := wanted[part.Mark]; found {
				shared += part.Bytes
			}
		}
		if shared > most && 2*shared >= min(total, wantedBytes) {
			best, most = known, shared
		}
	}
	return best
}

func spoken(part prefix.Part) bool {
	return part.Group == prefix.Messages && part.Role != prefix.SystemRole
}

func (t *turns) add(finished *turn, earlier *turn) {
	if t.limit == 0 || len(finished.parts) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if earlier != nil {
		finished.conversation, finished.number = earlier.conversation, earlier.number+1
	} else {
		t.conversations++
		finished.conversation, finished.number = t.conversations, 1
	}
	if len(t.kept) == t.limit {
		oldest := t.kept[0]
		if t.byKey[oldest.lookup()] == oldest {
			delete(t.byKey, oldest.lookup())
		}
		t.kept = slices.Delete(t.kept, 0, 1)
	}
	t.kept = append(t.kept, finished)
	t.byKey[finished.lookup()] = finished
}

func (t *turns) list(now time.Time) []*tesserav1.Turn {
	t.mu.Lock()
	defer t.mu.Unlock()
	listed := make([]*tesserav1.Turn, 0, len(t.kept))
	for _, known := range t.kept {
		listed = append(listed, &tesserav1.Turn{
			AgeMs:              uint64(max(now.Sub(known.at).Milliseconds(), 0)),
			Conversation:       known.conversation,
			Number:             known.number,
			WorkerId:           string(known.worker),
			ModelSha256:        known.digest,
			PromptTokens:       known.finished.PromptTokens,
			CachedPromptTokens: known.finished.CachedPromptTokens,
			GeneratedTokens:    known.finished.GeneratedTokens,
			PromptMs:           known.finished.PromptMs,
			QueuedMs:           uint64(known.queued.Milliseconds()),
			RereadTokens:       uint32(known.reread.tokens),
			RereadMs:           known.reread.ms,
			Cause:              known.reread.cause,
			ChangedFields:      known.reread.fields,
		})
	}
	return listed
}

func (c *Coordinator) explain(current *attempt, answer Answer) []any {
	s := current.shape
	if c.config.KeptTurns == 0 || len(s.prefixes) == 0 {
		return nil
	}
	now := time.Now()
	finished := &turn{
		at: now, digest: s.digest, api: s.api, key: s.prefixes[len(s.prefixes)-1].Key, parts: s.parts,
		worker: current.worker, session: current.session, queued: answer.Queued, finished: answer.Finished,
	}
	left := false
	if s.earlier != nil && s.earlier.worker != current.worker {
		c.mu.Lock()
		owner := c.members.members[s.earlier.worker]
		left = owner == nil || owner.session != s.earlier.session || !owner.active()
		c.mu.Unlock()
	}
	finished.reread = explainReread(finished, s.earlier, left, c.config.RereadTokens)
	c.turns.add(finished, s.earlier)
	if finished.reread.tokens == 0 {
		return nil
	}
	details := []any{"reread_tokens", finished.reread.tokens, "reread", time.Duration(finished.reread.ms * float64(time.Millisecond)).Round(time.Millisecond),
		"reread_cause", strings.ToLower(strings.TrimPrefix(finished.reread.cause.String(), "CAUSE_"))}
	if len(finished.reread.fields) > 0 {
		details = append(details, "changed_fields", strings.Join(finished.reread.fields, ","))
	}
	return details
}

func explainReread(current, earlier *turn, left bool, smallest int) reread {
	prompt, cached := int(current.finished.PromptTokens), int(current.finished.CachedPromptTokens)
	total := bytesOf(current.parts)
	if earlier == nil || prompt == 0 || total == 0 {
		return reread{}
	}
	compared := compareParts(earlier.parts, current.parts)
	tokens := func(bytes int) int { return int(float64(prompt) * float64(bytes) / float64(total)) }
	seen, answer := tokens(compared.seen), tokens(compared.answer)
	if len(compared.fields) == 0 {
		seen = int(earlier.finished.PromptTokens)
		if compared.added > 0 {
			answer = max(prompt-seen, 0) * compared.answer / compared.added
		}
	}
	seen = min(seen+min(answer, int(earlier.finished.GeneratedTokens)), prompt)
	found := reread{tokens: seen - cached}
	if found.tokens < smallest {
		return reread{}
	}
	if processed := prompt - cached; processed > 0 {
		found.ms = current.finished.PromptMs * float64(found.tokens) / float64(processed)
	}
	lost := whereItWent(current, earlier, left)
	untouched := tokens(compared.untouched)
	switch {
	case len(compared.fields) > 0 && (lost == tesserav1.Cause_CAUSE_UNSPECIFIED || seen-untouched >= untouched-cached):
		found.cause, found.fields = compared.cause, compared.fields
	case len(compared.fields) == 0 && cached+rereadSlack >= int(earlier.finished.PromptTokens):
		found.cause = tesserav1.Cause_CAUSE_ANSWER
	case lost != tesserav1.Cause_CAUSE_UNSPECIFIED:
		found.cause = lost
	default:
		found.cause, found.fields = insideTheSlot(current, earlier, compared.settings)
	}
	return found
}

func whereItWent(current, earlier *turn, left bool) tesserav1.Cause {
	switch {
	case current.worker != earlier.worker && left:
		return tesserav1.Cause_CAUSE_WORKER_LEFT
	case current.worker != earlier.worker:
		return tesserav1.Cause_CAUSE_MOVED
	case current.finished.EarlierTurn == tesserav1.Place_PLACE_BUSY:
		return tesserav1.Cause_CAUSE_BUSY
	case current.finished.EarlierTurn == tesserav1.Place_PLACE_BRANCHED:
		return tesserav1.Cause_CAUSE_BRANCHED
	case current.finished.EarlierTurn != tesserav1.Place_PLACE_GONE:
		return tesserav1.Cause_CAUSE_UNSPECIFIED
	case time.Duration(current.finished.MemoryAgeMs)*time.Millisecond < current.at.Sub(earlier.at):
		return tesserav1.Cause_CAUSE_RESTARTED
	default:
		return tesserav1.Cause_CAUSE_PUSHED_OUT
	}
}

func insideTheSlot(current, earlier *turn, settings []string) (tesserav1.Cause, []string) {
	if current.finished.MatchingPromptTokens != nil {
		matching := int(current.finished.GetMatchingPromptTokens())
		if matching-int(current.finished.CachedPromptTokens) > int(earlier.finished.PromptTokens)-matching {
			return tesserav1.Cause_CAUSE_ENGINE, nil
		}
		if len(settings) == 0 {
			return tesserav1.Cause_CAUSE_TEMPLATE, nil
		}
	}
	if len(settings) > 0 {
		return tesserav1.Cause_CAUSE_SETTINGS, settings
	}
	return tesserav1.Cause_CAUSE_UNKNOWN, nil
}

type comparison struct {
	cause     tesserav1.Cause
	fields    []string
	settings  []string
	seen      int
	untouched int
	answer    int
	added     int
}

func compareParts(earlier, parts []prefix.Part) comparison {
	var result comparison
	now := grouped(parts)
	before := grouped(earlier)
	marks := make(map[uint64]struct{}, len(earlier))
	for _, part := range earlier {
		marks[part.Mark] = struct{}{}
	}
	for _, part := range parts {
		if _, known := marks[part.Mark]; known && part.Group != prefix.Settings {
			result.seen += part.Bytes
		} else if was := before[part.Group]; isSystem(part) && part.Index < len(was) && isSystem(was[part.Index]) {
			result.seen += min(part.Bytes, was[part.Index].Bytes)
		}
	}
	for _, change := range []struct {
		group prefix.Group
		cause tesserav1.Cause
	}{{prefix.Tools, tesserav1.Cause_CAUSE_TOOLS}, {prefix.System, tesserav1.Cause_CAUSE_SYSTEM}, {prefix.Messages, tesserav1.Cause_CAUSE_MESSAGES}} {
		was, is := before[change.group], now[change.group]
		same := 0
		for same < min(len(was), len(is)) && was[same].Mark == is[same].Mark {
			same++
		}
		if same == len(was) && (change.group == prefix.Messages || same == len(is)) {
			continue
		}
		result.fields = append(result.fields, prefix.Part{Section: sectionOf(is, was), Group: change.group, Index: same}.Field())
		if len(result.fields) > 1 {
			continue
		}
		result.cause = change.cause
		if same < len(is) && is[same].Role == prefix.SystemRole {
			result.cause = tesserav1.Cause_CAUSE_SYSTEM
		}
		if result.cause == tesserav1.Cause_CAUSE_MESSAGES {
			result.untouched = bytesOf(now[prefix.Tools]) + bytesOf(now[prefix.System]) + bytesOf(is[:same])
		}
	}
	if reply := len(before[prefix.Messages]); reply < len(now[prefix.Messages]) {
		result.added = bytesOf(now[prefix.Messages][reply:])
		next := now[prefix.Messages][reply]
		if _, known := marks[next.Mark]; !known && next.Role == prefix.AssistantRole {
			result.answer = next.Bytes
		}
	}
	result.settings = changedSettings(before[prefix.Settings], now[prefix.Settings])
	return result
}

func isSystem(part prefix.Part) bool {
	return part.Group == prefix.System || part.Role == prefix.SystemRole
}

func bytesOf(parts []prefix.Part) int {
	total := 0
	for _, part := range parts {
		if part.Group != prefix.Settings {
			total += part.Bytes
		}
	}
	return total
}

func sectionOf(lists ...[]prefix.Part) string {
	for _, parts := range lists {
		if len(parts) > 0 {
			return parts[0].Section
		}
	}
	return ""
}

func grouped(parts []prefix.Part) map[prefix.Group][]prefix.Part {
	groups := make(map[prefix.Group][]prefix.Part)
	for _, part := range parts {
		groups[part.Group] = append(groups[part.Group], part)
	}
	return groups
}

func changedSettings(was, is []prefix.Part) []string {
	var changed []string
	for _, pair := range [][2][]prefix.Part{{is, was}, {was, is}} {
		for _, part := range pair[0] {
			if !slices.ContainsFunc(pair[1], func(other prefix.Part) bool { return other.Index == part.Index && other.Mark == part.Mark }) &&
				!slices.Contains(changed, part.Field()) {
				changed = append(changed, part.Field())
			}
		}
	}
	return changed
}
