package memory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/prefix"
)

type fakeEngine struct {
	t         *testing.T
	directory string
	fileBytes int
	fail      string

	mu       sync.Mutex
	slots    map[int]string
	using    map[int]bool
	saves    int
	restores int
}

func (f *fakeEngine) enter(slot int) func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.using[slot] {
		f.t.Errorf("slot %d was used twice at once", slot)
	}
	f.using[slot] = true
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.using[slot] = false
	}
}

func transcript(messages []engine.Message) string {
	var text strings.Builder
	for _, message := range messages {
		fmt.Fprintf(&text, "%s:%s|", message.Role, message.Content)
	}
	return text.String()
}

func (f *fakeEngine) Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	slot := *request.Slot
	defer f.enter(slot)()
	if err := ctx.Err(); err != nil {
		return engine.Result{}, err
	}
	asked := transcript(request.Messages)
	f.mu.Lock()
	known, shared := f.slots[slot], 0
	for shared < min(len(known), len(asked)) && known[shared] == asked[shared] {
		shared++
	}
	f.slots[slot] = asked + "assistant:reply|"
	f.mu.Unlock()
	if err := emit("reply"); err != nil {
		return engine.Result{}, err
	}
	var result engine.Result
	result.Timings.CachedPromptTokens = shared
	result.Timings.ProcessedPromptTokens = len(asked) - shared
	result.Timings.GeneratedTokens = 5
	result.Timings.PromptPerSecond = 1000
	return result, nil
}

func (f *fakeEngine) Forward(ctx context.Context, request engine.ForwardRequest, emit func(engine.ForwardEvent) error) (engine.Result, error) {
	encoded, err := json.Marshal(request.Body)
	if err != nil {
		return engine.Result{}, err
	}
	return f.Chat(ctx, engine.ChatRequest{Slot: request.Slot, Messages: []engine.Message{{Role: "raw", Content: strings.TrimSuffix(string(encoded), "]}")}}}, func(string) error {
		return emit(engine.ForwardEvent{Data: []byte("{}"), Visible: true})
	})
}

func (f *fakeEngine) SaveSlot(ctx context.Context, slot int, file string) error {
	defer f.enter(slot)()
	if f.fail == "save" {
		return errors.New("save failed")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saves++
	content := f.slots[slot]
	return os.WriteFile(filepath.Join(f.directory, file), []byte(content+strings.Repeat("\x00", max(f.fileBytes-len(content), 0))), 0o600)
}

func (f *fakeEngine) RestoreSlot(ctx context.Context, slot int, file string) error {
	defer f.enter(slot)()
	if f.fail == "restore" {
		return errors.New("restore failed")
	}
	content, err := os.ReadFile(filepath.Join(f.directory, file))
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.restores++
	f.slots[slot] = strings.TrimRight(string(content), "\x00")
	return nil
}

func settings(directory string) Config {
	return Config{Directory: directory, Identity: "model", LimitBytes: 1 << 20, HourlyBytes: 1 << 30,
		MaxAge: time.Hour, MinSaving: 100 * time.Millisecond, TransferTimeout: time.Second}
}

func open(t *testing.T, slots int, config Config) (*Memory, *fakeEngine) {
	t.Helper()
	fake := &fakeEngine{t: t, directory: config.Directory, slots: map[int]string{}, using: map[int]bool{}}
	m, err := Open(fake, slots, 1000, config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return m, fake
}

type chat []engine.Message

func (c chat) boundaries() []prefix.Boundary {
	var chain prefix.Chain
	var boundaries []prefix.Boundary
	for _, message := range c {
		boundaries = append(boundaries, chain.Add(message.Role, message.Content))
	}
	return boundaries
}

func begin(name string) chat {
	return chat{{Role: "user", Content: name + strings.Repeat(" context", 100)}}
}

func (c *chat) ask(t *testing.T, m *Memory) (reused int) {
	t.Helper()
	result, err := m.Chat(t.Context(), engine.ChatRequest{Messages: *c}, func(string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	*c = append(*c, engine.Message{Role: "assistant", Content: "reply"}, engine.Message{Role: "user", Content: "more"})
	return result.Timings.CachedPromptTokens
}

func TestForgottenConversationReturnsFromDisk(t *testing.T) {
	m, fake := open(t, 1, settings(t.TempDir()))
	a, b := begin("a"), begin("b")
	a.ask(t, m)
	b.ask(t, m)
	if reused := a.ask(t, m); reused < 800 || fake.restores != 1 {
		t.Fatalf("reused %d characters after %d restores", reused, fake.restores)
	}
	if reused := a.ask(t, m); reused < 800 || fake.restores != 1 {
		t.Fatalf("a conversation already in its slot reused %d characters after %d restores", reused, fake.restores)
	}
}

func TestSharedSystemPromptDoesNotEraseAnotherConversation(t *testing.T) {
	m, _ := open(t, 1, settings(t.TempDir()))
	system := engine.Message{Role: "system", Content: strings.Repeat("rules ", 50)}
	a, b := append(chat{system}, begin("a")...), append(chat{system}, begin("b")...)
	a.ask(t, m)
	b.ask(t, m)
	if reused := a.ask(t, m); reused < 1000 {
		t.Fatalf("only %d characters survived another chat with the same system prompt", reused)
	}
}

func TestConversationsSurviveRestart(t *testing.T) {
	config := settings(t.TempDir())
	m, _ := open(t, 2, config)
	a, b := begin("a"), begin("b")
	a.ask(t, m)
	b.ask(t, m)
	m.SaveAll(t.Context())
	before := m.Keys()

	restarted, fake := open(t, 2, config)
	if after := restarted.Keys(); !slices.Equal(before, after) {
		t.Fatalf("remembered %d keys before the restart and %d after", len(before), len(after))
	}
	if a.ask(t, restarted) < 800 || b.ask(t, restarted) < 800 || fake.restores != 2 {
		t.Fatalf("conversations were read again after a restart, %d restores", fake.restores)
	}
	config.Identity = "another model"
	other, _ := open(t, 2, config)
	if len(other.Keys()) != 0 || len(storedFiles(t, config.Directory)) != 0 {
		t.Fatal("state from another model was kept")
	}
}

func storedFiles(t *testing.T, directory string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(directory, "*"+extension))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestStorageStaysWithinLimits(t *testing.T) {
	t.Run("total size", func(t *testing.T) {
		config := settings(t.TempDir())
		config.LimitBytes = 10_000
		m, fake := open(t, 1, config)
		fake.fileBytes = 3000
		for i := range 20 {
			c := begin(fmt.Sprint("chat", i))
			c.ask(t, m)
			var total int64
			for _, file := range storedFiles(t, config.Directory) {
				info, err := os.Stat(file)
				if err != nil {
					t.Fatal(err)
				}
				total += info.Size()
			}
			if total > config.LimitBytes {
				t.Fatalf("%d bytes are stored with a limit of %d", total, config.LimitBytes)
			}
		}
		if fake.saves < 15 {
			t.Fatalf("only %d conversations were saved", fake.saves)
		}
	})
	t.Run("hourly writes", func(t *testing.T) {
		config := settings(t.TempDir())
		config.HourlyBytes = 10_000
		m, fake := open(t, 1, config)
		fake.fileBytes = 3000
		for i := range 20 {
			c := begin(fmt.Sprint("chat", i))
			c.ask(t, m)
		}
		if fake.saves != 3 {
			t.Fatalf("saved %d files of 3000 bytes with an hourly limit of 10000", fake.saves)
		}
	})
	t.Run("free space", func(t *testing.T) {
		config := settings(t.TempDir())
		config.MinFreeBytes = 1 << 62
		m, fake := open(t, 1, config)
		a, b := begin("a"), begin("b")
		a.ask(t, m)
		b.ask(t, m)
		if fake.saves != 0 {
			t.Fatal("a conversation was saved on a full disk")
		}
	})
	t.Run("short conversations", func(t *testing.T) {
		config := settings(t.TempDir())
		config.MinSaving = time.Minute
		m, fake := open(t, 1, config)
		a, b := begin("a"), begin("b")
		a.ask(t, m)
		b.ask(t, m)
		if fake.saves != 0 {
			t.Fatal("saved a conversation that is quick to read again")
		}
	})
	t.Run("age", func(t *testing.T) {
		config := settings(t.TempDir())
		m, _ := open(t, 1, config)
		a := begin("a")
		a.ask(t, m)
		m.SaveAll(t.Context())
		m.Expire(time.Now().Add(2 * time.Hour))
		if len(storedFiles(t, config.Directory)) != 0 {
			t.Fatal("an old conversation was kept")
		}
	})
}

func TestUnchangedConversationIsWrittenOnce(t *testing.T) {
	config := settings(t.TempDir())
	m, fake := open(t, 1, config)
	a := begin("a")
	a.ask(t, m)
	for range 5 {
		m.SaveAll(t.Context())
	}
	if fake.saves != 1 {
		t.Fatalf("the same conversation was written %d times", fake.saves)
	}
	a.ask(t, m)
	m.SaveAll(t.Context())
	if files := storedFiles(t, config.Directory); fake.saves != 2 || len(files) != 1 {
		t.Fatalf("%d files remain after %d writes of one growing conversation", len(files), fake.saves)
	}
}

func TestFailuresFallBackToReadingAgain(t *testing.T) {
	for _, failure := range []string{"save", "restore"} {
		t.Run(failure, func(t *testing.T) {
			config := settings(t.TempDir())
			m, fake := open(t, 1, config)
			fake.fail = failure
			a, b := begin("a"), begin("b")
			a.ask(t, m)
			b.ask(t, m)
			if reused := a.ask(t, m); reused > 10 {
				t.Fatalf("reused %d characters although the %s failed", reused, failure)
			}
			fake.fail = ""
			if saved := m.disk.find(a.boundaries()[:1], 0); saved != nil {
				t.Fatal("a file that could not be restored is still offered")
			}
		})
	}
}

func TestDamagedStorageIsIgnored(t *testing.T) {
	for name, damage := range map[string]func(directory, file string) error{
		"missing file":   func(_, file string) error { return os.Remove(file) },
		"truncated file": func(_, file string) error { return os.Truncate(file, 3) },
		"broken index":   func(d, _ string) error { return os.WriteFile(filepath.Join(d, indexFile), []byte("{"), 0o600) },
		"missing index":  func(d, _ string) error { return os.Remove(filepath.Join(d, indexFile)) },
		"path escape": func(d, _ string) error {
			return os.WriteFile(filepath.Join(d, indexFile), []byte(`{"identity":"model","entries":[null,{"file":"../outside.kv","tokens":1,"bytes":1,"boundaries":[{"key":"00000000000000000000000000000000","bytes":1}]}]}`), 0o600)
		},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			outside := filepath.Join(root, "outside.kv")
			if err := os.WriteFile(outside, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			config := settings(filepath.Join(root, "store"))
			m, _ := open(t, 1, config)
			a := begin("a")
			a.ask(t, m)
			m.SaveAll(t.Context())
			if err := damage(config.Directory, storedFiles(t, config.Directory)[0]); err != nil {
				t.Fatal(err)
			}
			again, _ := open(t, 1, config)
			if len(again.Keys()) != 0 || len(storedFiles(t, config.Directory)) != 0 {
				t.Fatal("damaged state was trusted or left behind")
			}
			if _, err := os.Stat(outside); err != nil {
				t.Fatalf("a file outside the store was touched: %v", err)
			}
			a.ask(t, again)
		})
	}
}

func TestDirectoryIsPrivate(t *testing.T) {
	directory := t.TempDir()
	if err := os.Chmod(directory, 0o755); err != nil {
		t.Fatal(err)
	}
	open(t, 1, settings(directory))
	if info, err := os.Stat(directory); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("conversation storage has mode %v, %v", info.Mode(), err)
	}
}

func TestWithoutStorageSlotsStillWork(t *testing.T) {
	m, fake := open(t, 2, Config{})
	a, b := begin("a"), begin("b")
	a.ask(t, m)
	b.ask(t, m)
	if a.ask(t, m) < 800 || b.ask(t, m) < 800 {
		t.Fatal("two conversations did not keep their own slots")
	}
	m.SaveAll(t.Context())
	m.Expire(time.Now())
	if fake.saves != 0 {
		t.Fatal("wrote to disk although storage is off")
	}
}

func TestManyConversationsAtOnce(t *testing.T) {
	config := settings(t.TempDir())
	config.LimitBytes = 20_000
	m, _ := open(t, 4, config)
	slots := make(chan struct{}, 4)
	var group sync.WaitGroup
	for client := range 24 {
		group.Go(func() {
			random := rand.New(rand.NewPCG(uint64(client), 1))
			c := begin(fmt.Sprint("client", client))
			for range 25 {
				slots <- struct{}{}
				ctx, cancel := context.WithCancel(t.Context())
				stop := random.IntN(5) == 0
				answer := ""
				_, err := m.Chat(ctx, engine.ChatRequest{Messages: c}, func(text string) error {
					answer += text
					if stop {
						return errors.New("client left")
					}
					return nil
				})
				cancel()
				<-slots
				if stop != (err != nil) {
					t.Errorf("got %v with stop=%v", err, stop)
				}
				if err == nil {
					c = append(c, engine.Message{Role: "assistant", Content: answer}, engine.Message{Role: "user", Content: "more"})
				}
				m.Keys()
			}
		})
	}
	group.Wait()
	for i, s := range m.slots {
		if s.busy {
			t.Errorf("slot %d was never released", i)
		}
	}
	for _, saved := range m.disk.entries {
		if saved.users != 0 {
			t.Error("a saved conversation is still marked as in use")
		}
	}
	if reopened, _ := open(t, 4, config); len(reopened.disk.entries) == 0 {
		t.Error("nothing was readable after the run")
	}
}

func TestKeysSeparateRolesAndMessages(t *testing.T) {
	seen := map[prefix.Key]string{}
	for name, messages := range map[string][][2]string{
		"one":     {{"user", "ab"}},
		"split":   {{"user", "a"}, {"user", "b"}},
		"role":    {{"assistant", "ab"}},
		"shifted": {{"usera", "b"}},
		"order":   {{"user", "b"}, {"user", "a"}},
	} {
		var chain prefix.Chain
		var last prefix.Boundary
		for _, message := range messages {
			last = chain.Add(message[0], message[1])
		}
		if other, taken := seen[last.Key]; taken {
			t.Errorf("%s and %s share a key", name, other)
		}
		seen[last.Key] = name
	}
}

func TestCodingToolConversationIsRecognizedWhenMarkersMove(t *testing.T) {
	m, fake := open(t, 1, settings(t.TempDir()))
	message := func(text string, marked bool) any {
		block := map[string]any{"type": "text", "text": text + strings.Repeat(" code", 100)}
		if marked {
			block["cache_control"] = map[string]any{"type": "ephemeral"}
		}
		return map[string]any{"role": "user", "content": []any{block}}
	}
	ask := func(messages ...any) {
		t.Helper()
		body := map[string]any{"system": "rules", "tools": []any{map[string]any{"name": "read"}}, "messages": messages}
		if _, err := m.Forward(t.Context(), engine.ForwardRequest{Path: engine.MessagesPath, Body: body}, func(engine.ForwardEvent) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	ask(message("first", true))
	ask(message("another session", true))
	ask(message("first", false), map[string]any{"role": "assistant", "content": "done"}, message("second", true))
	if fake.restores != 1 {
		t.Fatalf("the returning session was restored %d times", fake.restores)
	}
	ask(message("first", false), map[string]any{"role": "assistant", "content": "done"}, message("second", false), map[string]any{"role": "assistant", "content": "ok"}, message("third", true))
	if fake.restores != 1 || fake.saves > 2 {
		t.Fatalf("a session that kept its slot caused %d restores and %d saves", fake.restores, fake.saves)
	}
}
