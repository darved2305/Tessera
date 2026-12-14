package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

// errEndTime ends a worker when its owner wants the machine back.
var errEndTime = errors.New("the owner's end time was reached")

// ParseUntil reads when the owner wants the machine back: a clock time such
// as 18:00, meaning the next time the clock shows it, a length of time such
// as 90m, or an RFC 3339 time. The result carries no monotonic reading, so it
// is always compared with the wall clock, which keeps running while the
// computer sleeps.
func ParseUntil(value string, now time.Time) (time.Time, error) {
	now = now.Round(0)
	if length, err := time.ParseDuration(value); err == nil {
		if length <= 0 {
			return time.Time{}, fmt.Errorf("--until %s must be a positive length of time", value)
		}
		return now.Add(length), nil
	}
	if moment, err := time.Parse(time.RFC3339, value); err == nil {
		if !moment.After(now) {
			return time.Time{}, fmt.Errorf("--until %s has already passed", value)
		}
		return moment, nil
	}
	for _, layout := range []string{"15:04", "15:04:05"} {
		clock, err := time.ParseInLocation(layout, value, now.Location())
		if err != nil {
			continue
		}
		moment := time.Date(now.Year(), now.Month(), now.Day(), clock.Hour(), clock.Minute(), clock.Second(), 0, now.Location())
		if !moment.After(now) {
			moment = time.Date(now.Year(), now.Month(), now.Day()+1, clock.Hour(), clock.Minute(), clock.Second(), 0, now.Location())
		}
		return moment, nil
	}
	return time.Time{}, fmt.Errorf("--until %q must be a clock time such as 18:00, a length such as 90m, or an RFC 3339 time", value)
}

// endTime stops the worker at the owner's end time. Timers count time the
// computer was awake, so after a sleep the timer may fire late. reached
// checks the wall clock and is also called on every heartbeat and before
// every connection.
type endTime struct {
	at   time.Time
	stop context.CancelCauseFunc
}

func (e *endTime) watch(ctx context.Context) {
	if e == nil {
		return
	}
	timer := time.NewTimer(time.Until(e.at))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if e.reached() {
				return
			}
			timer.Reset(time.Until(e.at))
		}
	}
}

func (e *endTime) reached() bool {
	if e == nil || time.Now().Before(e.at) {
		return false
	}
	e.stop(errEndTime)
	return true
}

// report adds the time left to a status about to be sent.
func (e *endTime) report(status *tesserav1.WorkerStatus) *tesserav1.WorkerStatus {
	if e == nil {
		return status
	}
	left := uint64(max(time.Until(e.at), 0).Milliseconds())
	status.LeavesInMs = &left
	return status
}
