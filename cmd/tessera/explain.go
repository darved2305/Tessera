package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/config"
)

type reason struct{ short, advice string }

var reasons = map[tesserav1.Cause]reason{
	tesserav1.Cause_CAUSE_TOOLS: {"the tool list changed",
		"Keep the tool list and its order the same for a whole conversation."},
	tesserav1.Cause_CAUSE_SYSTEM: {"the system prompt changed",
		"Look for a date, an ID or a count that differs on every request. For Claude Code set CLAUDE_CODE_ATTRIBUTION_HEADER=0."},
	tesserav1.Cause_CAUSE_MESSAGES: {"an earlier message changed",
		"The client edited, removed or shortened its history. Everything after that point is read again."},
	tesserav1.Cause_CAUSE_SETTINGS: {"a setting that is part of the prompt changed",
		"Keep this setting the same for a whole conversation."},
	tesserav1.Cause_CAUSE_ANSWER: {"the previous answer came back in another form",
		"Usual for models that think, because their thoughts are not sent back. Only that answer is read again."},
	tesserav1.Cause_CAUSE_TEMPLATE: {"the model's template wrote older messages differently",
		"The request did not change. Some templates drop earlier thoughts or insert the date. Another template or model avoids it."},
	tesserav1.Cause_CAUSE_ENGINE: {"the engine could not reuse a matching prompt",
		"The prompts matched. Some model types cannot go back to an earlier point, see the engine's log."},
	tesserav1.Cause_CAUSE_MOVED: {"another worker answered",
		"The worker that knew this conversation was expected to take longer."},
	tesserav1.Cause_CAUSE_WORKER_LEFT: {"the worker that knew it left",
		"Nothing to change if its owner took it back."},
	tesserav1.Cause_CAUSE_RESTARTED: {"the engine restarted",
		"Look for a crash in the worker's log. Saved conversations survive a planned stop."},
	tesserav1.Cause_CAUSE_PUSHED_OUT: {"other conversations took its place",
		"Start the worker with more --slots, or let it save conversations if that is turned off."},
	tesserav1.Cause_CAUSE_BUSY: {"it was still answering in the same conversation",
		"Two requests shared one history at the same time, and only one can use the saved copy."},
	tesserav1.Cause_CAUSE_BRANCHED: {"the conversation had gone on in another direction",
		"The saved copy belongs to a longer branch that was worth more than this one."},
	tesserav1.Cause_CAUSE_UNKNOWN: {"unknown",
		"Nothing in the request changed, and the worker could not report enough to tell."},
}

func explainTurns(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("explain", &cfg, stderr)
	flags.StringVar(&cfg.Status.Coordinator, "coordinator", cfg.Status.Coordinator, "coordinator `address`")
	flags.StringVar(&cfg.Status.TokenFile, "token-file", cfg.Status.TokenFile, "admin token `file` from the coordinator")
	all := flags.Bool("all", false, "also show the turns that were not slow")
	asJSON := flags.Bool("json", false, "print every turn as JSON")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	return askCluster(ctx, cfg.Status, func(ctx context.Context, cluster tesserav1.ClusterServiceClient) error {
		listed, err := cluster.ListTurns(ctx, &tesserav1.ListTurnsRequest{})
		if err != nil {
			return fmt.Errorf("list turns at %s: %w", cfg.Status.Coordinator, err)
		}
		if *asJSON {
			return printJSON(stdout, listed)
		}
		if !listed.Enabled {
			return errors.New("the coordinator keeps no turns, set serve.kept_turns above 0")
		}
		return printTurns(stdout, listed.Turns, *all, time.Now())
	})
}

func printTurns(w io.Writer, turns []*tesserav1.Turn, all bool, now time.Time) error {
	if len(turns) == 0 {
		_, err := fmt.Fprintln(w, "No requests have been answered yet.")
		return err
	}
	var text strings.Builder
	table := tabwriter.NewWriter(&text, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "TIME\tTURN\tWORKER\tPROMPT\tREUSED\tREAD AGAIN\tDELAY\tWHY")
	type cost struct {
		turns int
		ms    float64
	}
	costs := make(map[tesserav1.Cause]cost)
	followUps, slow, lost := 0, 0, 0.0
	for _, turn := range turns {
		isSlow := turn.RereadTokens > 0
		if turn.Number > 1 {
			followUps++
		}
		if isSlow {
			slow++
			lost += turn.RereadMs
			known := costs[turn.Cause]
			costs[turn.Cause] = cost{known.turns + 1, known.ms + turn.RereadMs}
		}
		if !isSlow && !all {
			continue
		}
		again, delay, why := "-", "-", "first turn"
		if turn.Number > 1 {
			why = "ok"
		}
		if isSlow {
			again, delay, why = fmt.Sprintf("~%d", turn.RereadTokens), seconds(turn.RereadMs), describeCause(turn)
		}
		fmt.Fprintf(table, "%s\t%d.%d\t%s\t%d\t%d\t%s\t%s\t%s\n",
			now.Add(-time.Duration(turn.AgeMs)*time.Millisecond).Format(time.TimeOnly), turn.Conversation, turn.Number,
			turn.WorkerId, turn.PromptTokens, turn.CachedPromptTokens, again, delay, why)
	}
	if err := table.Flush(); err != nil {
		return err
	}
	if slow == 0 {
		if !all {
			text.Reset()
		}
		fmt.Fprintf(&text, "No text was read again in %s.\n", plural(followUps, "follow-up"))
		_, err := io.WriteString(w, printable(text.String()))
		return err
	}
	fmt.Fprintf(&text, "\n%d of %s read old text again, about %s in total.\n", slow, plural(followUps, "follow-up"), seconds(lost))
	causes := slices.SortedFunc(maps.Keys(costs), func(a, b tesserav1.Cause) int {
		return cmp.Or(cmp.Compare(costs[b].ms, costs[a].ms), cmp.Compare(a, b))
	})
	for _, cause := range causes {
		known := reasonFor(cause)
		fmt.Fprintf(&text, "\n%s: %s, %s\n  %s\n", known.short, plural(costs[cause].turns, "time"), seconds(costs[cause].ms), known.advice)
	}
	_, err := io.WriteString(w, printable(text.String()))
	return err
}

func reasonFor(cause tesserav1.Cause) reason {
	if known, found := reasons[cause]; found {
		return known
	}
	return reasons[tesserav1.Cause_CAUSE_UNKNOWN]
}

func describeCause(turn *tesserav1.Turn) string {
	why := reasonFor(turn.Cause).short
	if len(turn.ChangedFields) > 0 {
		why += " (" + strings.Join(turn.ChangedFields, ", ") + ")"
	}
	return why
}

func seconds(ms float64) string { return fmt.Sprintf("%.1f s", ms/1000) }
