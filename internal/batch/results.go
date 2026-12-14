package batch

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"syscall"
)

// Saved is what a results file holds for one batch. Every line in it has been
// checked against the request it says it answers.
type Saved struct {
	// Answered holds the IDs with a final answer, Failed those without one.
	Answered map[string]bool
	Failed   map[string]bool
	// Models lists, for each model name requested, the files that answered.
	Models map[string][]string

	run  string
	size int64  // where the last whole line ends
	tail []byte // what follows it, when the file does not end in a newline
}

// check reads a results file and refuses one that does not belong to these
// requests: an answer to a request that has since changed, an answer to a
// request that is not in the batch, a second answer, or a damaged line. Only
// a last line cut short is allowed, because that is what a crash leaves.
func check(input io.Reader, items []Item) (*Saved, error) {
	saved := &Saved{Answered: map[string]bool{}, Failed: map[string]bool{}, Models: map[string][]string{}}
	wanted := make(map[string]Item, len(items))
	for _, item := range items {
		wanted[item.CustomID] = item
	}
	var changed []string
	lines := bufio.NewReader(input)
	for number := 1; ; number++ {
		line, err := lines.ReadBytes('\n')
		last := errors.Is(err, io.EOF)
		if err != nil && !last {
			return nil, fmt.Errorf("read results: %w", err)
		}
		if last && cutShort(line) {
			saved.tail = line
		} else if len(bytes.TrimSpace(line)) > 0 {
			outcome, err := parseOutcome(line)
			if err != nil {
				return nil, fmt.Errorf("results line %d: %w", number, err)
			}
			saved.run = outcome.Run
			switch item, found := wanted[outcome.CustomID]; {
			case !outcome.Succeeded():
				// One taken out of the batch after it failed is of no interest.
				if found {
					saved.Failed[outcome.CustomID] = true
				}
			case !found:
				return nil, fmt.Errorf("results line %d answers request %s, which is not in this batch", number, outcome.CustomID)
			case saved.Answered[outcome.CustomID]:
				return nil, fmt.Errorf("results line %d answers request %s a second time", number, outcome.CustomID)
			case outcome.Request != item.Fingerprint():
				changed = append(changed, outcome.CustomID)
			default:
				saved.Answered[outcome.CustomID] = true
				saved.addModel(item.model(), outcome.Response.ModelSHA256)
			}
		}
		if !last {
			saved.size += int64(len(line))
			continue
		}
		if saved.tail == nil {
			saved.tail = line
		}
		break
	}
	if len(changed) > 0 {
		shown := strings.Join(changed[:min(len(changed), 5)], ", ")
		return nil, fmt.Errorf("%d requests changed after they were answered (%s): give them new IDs or use a new results file", len(changed), shown)
	}
	for id := range saved.Answered {
		delete(saved.Failed, id)
	}
	return saved, nil
}

func (s *Saved) addModel(name, digest string) {
	if digest != "" && !slices.Contains(s.Models[name], digest) {
		s.Models[name] = append(s.Models[name], digest)
	}
}

func parseOutcome(line []byte) (Outcome, error) {
	var outcome Outcome
	if err := json.Unmarshal(line, &outcome); err != nil {
		return outcome, fmt.Errorf("damaged: %w", err)
	}
	if outcome.CustomID == "" || (outcome.Response == nil) == (outcome.Error == nil) {
		return outcome, errors.New("not a batch result")
	}
	if outcome.Run == "" || outcome.Request == "" {
		return outcome, errors.New("it does not say which request it answers, so it cannot be reused: use a new results file")
	}
	return outcome, nil
}

// cutShort reports whether a line is the beginning of an outcome as Record
// writes it, and not some other damage.
func cutShort(line []byte) bool {
	const opening = `{"custom_id":"`
	if len(line) == 0 || !strings.HasPrefix(string(line), opening) && !strings.HasPrefix(opening, string(line)) {
		return false
	}
	var value json.RawMessage
	return errors.Is(json.NewDecoder(bytes.NewReader(line)).Decode(&value), io.ErrUnexpectedEOF)
}

// Results is an open results file. One process at a time may hold it.
type Results struct {
	// Saved is what the file held when it was opened.
	Saved *Saved
	// Run names this batch's requests to the coordinator. A resumed batch
	// keeps its run, so an answer the file just missed is not worked out twice.
	Run string
	// Repaired is true when the last line was cut short and has been removed.
	Repaired bool

	file   *os.File
	items  []Item
	broken error
}

// OpenResults opens or creates the results of a batch and checks what is
// already there. The file is left as it was unless every check passes.
func OpenResults(path string, items []Item) (*Results, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open results: %w", err)
	}
	r := &Results{file: file, items: items}
	if err := r.resume(); err != nil {
		file.Close()
		return nil, err
	}
	return r, nil
}

func (r *Results) resume() error {
	if info, err := r.file.Stat(); err != nil {
		return fmt.Errorf("open results: %w", err)
	} else if !info.Mode().IsRegular() {
		return errors.New("the results must be a regular file")
	}
	// Two runs sharing a file would answer everything twice, and one could
	// remove a line the other is still writing.
	if err := syscall.Flock(int(r.file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errors.Is(err, syscall.EWOULDBLOCK) {
		return errors.New("another batch is writing to this results file")
	} else if err != nil {
		return fmt.Errorf("lock results: %w", err)
	}
	saved, err := r.Check()
	if err != nil {
		return err
	}
	r.Saved, r.Run = saved, saved.run
	if r.Run == "" {
		r.Run = rand.Text()
	}
	switch {
	case len(saved.tail) == 0:
	case cutShort(saved.tail):
		if err := r.file.Truncate(saved.size); err != nil {
			return fmt.Errorf("remove the result that was cut short: %w", err)
		}
		r.Repaired = true
	default: // whole, but for its newline
		return r.append(nil)
	}
	return nil
}

// Check reads the file again from the start.
func (r *Results) Check() (*Saved, error) {
	info, err := r.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("read results: %w", err)
	}
	return check(io.NewSectionReader(r.file, 0, info.Size()), r.items)
}

// Pending lists the requests that still need an answer.
func (r *Results) Pending() []Item {
	return slices.DeleteFunc(slices.Clone(r.items), func(item Item) bool { return r.Saved.Answered[item.CustomID] })
}

// Record adds one outcome. After a write fails it accepts nothing more, so
// nothing lands behind a line cut short. Calls must not overlap.
func (r *Results) Record(outcome Outcome) error {
	line, err := json.Marshal(outcome)
	if err != nil {
		return fmt.Errorf("write results: %w", err)
	}
	return r.append(line)
}

func (r *Results) append(line []byte) error {
	if r.broken != nil {
		return r.broken
	}
	if _, err := r.file.Write(append(line, '\n')); err != nil {
		r.broken = fmt.Errorf("write results: %w", err)
	}
	return r.broken
}

// Close saves the file to disk and lets another run have it.
func (r *Results) Close() error {
	if err := errors.Join(r.file.Sync(), r.file.Close()); err != nil {
		return fmt.Errorf("save results: %w", err)
	}
	return nil
}
