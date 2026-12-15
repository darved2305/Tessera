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

type Saved struct {
	Answered map[string]bool
	Failed   map[string]bool
	Models   map[string][]string

	run  string
	size int64
	tail []byte
}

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
				saved.addModel(item.Model(), outcome.Response.ModelSHA256)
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

func cutShort(line []byte) bool {
	const opening = `{"custom_id":"`
	if len(line) == 0 || !strings.HasPrefix(string(line), opening) && !strings.HasPrefix(opening, string(line)) {
		return false
	}
	var value json.RawMessage
	return errors.Is(json.NewDecoder(bytes.NewReader(line)).Decode(&value), io.ErrUnexpectedEOF)
}

type Results struct {
	Saved    *Saved
	Run      string
	Repaired bool

	file   *os.File
	items  []Item
	broken error
}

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
	default:
		return r.append(nil)
	}
	return nil
}

func (r *Results) Check() (*Saved, error) {
	info, err := r.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("read results: %w", err)
	}
	return check(io.NewSectionReader(r.file, 0, info.Size()), r.items)
}

func (r *Results) Pending() []Item {
	return slices.DeleteFunc(slices.Clone(r.items), func(item Item) bool { return r.Saved.Answered[item.CustomID] })
}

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

func (r *Results) Close() error {
	if err := errors.Join(r.file.Sync(), r.file.Close()); err != nil {
		return fmt.Errorf("save results: %w", err)
	}
	return nil
}
