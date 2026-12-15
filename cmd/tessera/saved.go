package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/darved2305/Tessera/internal/api"
	"github.com/darved2305/Tessera/internal/batch"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/worker"
)

var savedCommands = map[string]command{
	"submit": submitBatch,
	"list":   listBatches,
	"status": batchStatus,
	"fetch":  fetchBatch,
	"cancel": cancelBatch,
}

type batchClient struct {
	api    string
	key    string
	client *http.Client
}

func newBatchClient(name string, args []string, stderr io.Writer, extra func(*flag.FlagSet)) (*batchClient, error) {
	cfg := config.Default()
	flags := newFlags("batch "+name, &cfg, stderr)
	flags.StringVar(&cfg.Batch.API, "api", cfg.Batch.API, "coordinator API `URL`")
	flags.StringVar(&cfg.Batch.APIKeyFile, "api-key-file", cfg.Batch.APIKeyFile, "API key `file`, the coordinator's own by default")
	if extra != nil {
		extra(flags)
	}
	if err := parseFlags(flags, &cfg, args); err != nil {
		return nil, err
	}
	key, err := readAPIKey(cfg.Batch.APIKeyFile)
	if err != nil {
		return nil, err
	}
	return &batchClient{api: strings.TrimSuffix(cfg.Batch.API, "/"), key: key, client: &http.Client{Timeout: 5 * time.Minute}}, nil
}

func (c *batchClient) call(ctx context.Context, method, path string, body io.Reader, header http.Header) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, method, c.api+api.BatchesPath+path, body)
	if err != nil {
		return nil, err
	}
	for name, values := range header {
		request.Header[name] = values
	}
	request.Header.Set("Authorization", "Bearer "+c.key)
	response, err := c.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("reach the coordinator: %w", err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("read the coordinator's answer: %w", err)
	}
	if response.StatusCode >= 300 {
		var failure struct {
			Error struct{ Message string } `json:"error"`
		}
		if json.Unmarshal(content, &failure) == nil && failure.Error.Message != "" {
			return nil, errors.New(printable(failure.Error.Message))
		}
		if response.StatusCode == http.StatusNotFound {
			return nil, errors.New("this coordinator does not keep batches, update it")
		}
		return nil, fmt.Errorf("the coordinator answered %s", response.Status)
	}
	return content, nil
}

func (c *batchClient) get(ctx context.Context, id string) (api.SavedBatch, error) {
	content, err := c.call(ctx, http.MethodGet, "/"+url.PathEscape(id), nil, nil)
	if err != nil {
		return api.SavedBatch{}, err
	}
	return api.DecodeBatch(content)
}

func submitBatch(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var input, deadline string
	client, err := newBatchClient("submit", args, stderr, func(flags *flag.FlagSet) {
		flags.StringVar(&input, "input", "", "requests `file`, one JSON line each in the OpenAI batch format")
		flags.StringVar(&deadline, "deadline", "", "give up on unanswered requests at this `time`: 08:00, 2h or an RFC 3339 time")
	})
	if err != nil {
		return err
	}
	if input == "" {
		return errors.New("--input is required")
	}
	content, err := os.ReadFile(input)
	if err != nil {
		return fmt.Errorf("read batch: %w", err)
	}
	items, err := batch.Read(bytes.NewReader(content))
	if err != nil {
		return err
	}
	path := ""
	if deadline != "" {
		at, err := worker.ParseUntil(deadline, time.Now())
		if err != nil {
			return errors.New(strings.Replace(err.Error(), "--until", "--deadline", 1))
		}
		path = "?deadline=" + url.QueryEscape(at.Format(time.RFC3339))
	}
	sum := sha256.Sum256(content)
	header := http.Header{"Content-Type": {"application/jsonl"}, "Idempotency-Key": {hex.EncodeToString(sum[:]) + "-" + url.QueryEscape(deadline)}}
	var answer []byte
	for try := 1; ; try++ {
		answer, err = client.call(ctx, http.MethodPost, path, bytes.NewReader(content), header)
		if err == nil || try == 3 || ctx.Err() != nil || !strings.HasPrefix(err.Error(), "reach the coordinator") {
			break
		}
		time.Sleep(time.Duration(try) * time.Second)
	}
	if err != nil {
		return err
	}
	saved, err := api.DecodeBatch(answer)
	if err != nil {
		return fmt.Errorf("read the coordinator's answer: %w", err)
	}
	if saved.AlreadySaved {
		fmt.Fprintf(stdout, "This file was already handed over as batch %s.\n", saved.ID)
	} else {
		fmt.Fprintf(stdout, "Batch %s is saved on the coordinator with %s. You can close this terminal.\n", saved.ID, plural(len(items), "request"))
	}
	fmt.Fprintf(stdout, "It gives up at %s.\nCollect the answers with: tessera batch fetch --id %s --output results.jsonl --wait\n",
		saved.Deadline.Local().Format("2006-01-02 15:04"), saved.ID)
	return nil
}

func listBatches(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	client, err := newBatchClient("list", args, stderr, nil)
	if err != nil {
		return err
	}
	content, err := client.call(ctx, http.MethodGet, "", nil, nil)
	if err != nil {
		return err
	}
	var listed struct{ Data []api.SavedBatch }
	if err := json.Unmarshal(content, &listed); err != nil {
		return fmt.Errorf("read the coordinator's answer: %w", err)
	}
	if len(listed.Data) == 0 {
		_, err := fmt.Fprintln(stdout, "The coordinator keeps no batches.")
		return err
	}
	table := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "BATCH\tSTATE\tANSWERED\tFAILED\tTOTAL\tSUBMITTED\tGIVES UP")
	for _, b := range listed.Data {
		fmt.Fprintf(table, "%s\t%s\t%d\t%d\t%d\t%s\t%s\n", b.ID, b.State, b.Answered, b.Failed, b.Total,
			b.Created.Local().Format("01-02 15:04"), b.Deadline.Local().Format("01-02 15:04"))
	}
	return table.Flush()
}

func describeSaved(b api.SavedBatch) string {
	text := fmt.Sprintf("Batch %s is %s: %d answered, %d failed, %d running, %d of %d left.\n",
		b.ID, b.State, b.Answered, b.Failed, b.Running, b.Total-b.Done(), b.Total)
	if b.LastProblem != "" {
		text += "Last problem: " + printable(b.LastProblem) + "\n"
	}
	return text
}

func batchStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var id string
	client, err := newBatchClient("status", args, stderr, func(flags *flag.FlagSet) { flags.StringVar(&id, "id", "", "batch `ID`") })
	if err != nil {
		return err
	}
	if id == "" {
		return errors.New("--id is required")
	}
	b, err := client.get(ctx, id)
	if err != nil {
		return err
	}
	_, err = io.WriteString(stdout, describeSaved(b))
	return err
}

func cancelBatch(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var id string
	client, err := newBatchClient("cancel", args, stderr, func(flags *flag.FlagSet) { flags.StringVar(&id, "id", "", "batch `ID`") })
	if err != nil {
		return err
	}
	if id == "" {
		return errors.New("--id is required")
	}
	content, err := client.call(ctx, http.MethodPost, "/"+url.PathEscape(id)+"/cancel", nil, nil)
	if err != nil {
		return err
	}
	b, err := api.DecodeBatch(content)
	if err != nil {
		return err
	}
	_, err = io.WriteString(stdout, describeSaved(b))
	return err
}

func fetchBatch(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var id, output string
	var wait bool
	var every time.Duration
	client, err := newBatchClient("fetch", args, stderr, func(flags *flag.FlagSet) {
		flags.StringVar(&id, "id", "", "batch `ID`")
		flags.StringVar(&output, "output", "", "results `file`; a rerun adds only the answers it does not have")
		flags.BoolVar(&wait, "wait", false, "keep collecting until every request has an answer")
		flags.DurationVar(&every, "every", 2*time.Second, "time between checks with --wait")
	})
	if err != nil {
		return err
	}
	if id == "" || output == "" || every <= 0 {
		return errors.New("--id and --output are required and --every must be positive")
	}
	if _, err := client.get(ctx, id); err != nil {
		return err
	}
	file, err := os.OpenFile(output, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open results: %w", err)
	}
	defer file.Close()
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("another fetch is writing to this results file")
	}
	have, err := savedLines(file, id)
	if err != nil {
		return err
	}
	for {
		b, err := client.get(ctx, id)
		if err != nil {
			return err
		}
		for have < b.Done() {
			content, err := client.call(ctx, http.MethodGet, fmt.Sprintf("/%s/results?after=%d", url.PathEscape(id), have), nil, nil)
			if err != nil {
				return err
			}
			if len(content) == 0 {
				break
			}
			if _, err := file.Write(content); err != nil {
				return fmt.Errorf("write results: %w", err)
			}
			have += bytes.Count(content, []byte("\n"))
		}
		if err := file.Sync(); err != nil {
			return fmt.Errorf("save results: %w", err)
		}
		finished := b.State == "finished" || b.State == "cancelled"
		if finished || !wait {
			fmt.Fprint(stdout, describeSaved(b))
			fmt.Fprintf(stdout, "%s has %s.\n", output, plural(have, "answer"))
			if finished && b.Failed > 0 {
				return fmt.Errorf("%d of %d requests have no answer", b.Failed, b.Total)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(every):
		}
	}
}

func savedLines(file *os.File, id string) (int, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	reader := bufio.NewReader(io.NewSectionReader(file, 0, info.Size()))
	count, kept := 0, int64(0)
	for {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				if err := file.Truncate(kept); err != nil {
					return 0, fmt.Errorf("remove the result that was cut short: %w", err)
				}
			}
			break
		}
		if err != nil {
			return 0, fmt.Errorf("read results: %w", err)
		}
		var outcome batch.Outcome
		if json.Unmarshal(line, &outcome) != nil || outcome.Run != id {
			return 0, fmt.Errorf("%s holds answers that are not from batch %s, use another file", file.Name(), id)
		}
		count++
		kept += int64(len(line))
	}
	_, err = file.Seek(kept, io.SeekStart)
	return count, err
}
