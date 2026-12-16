package owner

import "time"

type Reason string

const (
	Lending    Reason = ""
	Asked      Reason = "paused"
	InUse      Reason = "in use"
	Busy       Reason = "other programs are busy"
	MemoryLow  Reason = "memory is short"
	Unreadable Reason = "cannot tell whether the computer is in use"
	Starting   Reason = "checking whether the computer is in use"
)

type Rules struct {
	IdleAfter      time.Duration
	BusyCPUPercent float64
}

type Reading struct {
	Asked           bool
	Idle            time.Duration
	OtherCPUPercent float64
	MemoryCritical  bool
	AvailableBytes  uint64
	NeededBytes     uint64
	Known           bool
	Failed          bool
}

type Judge struct {
	rules   Rules
	lending bool
	lastUse time.Time
	use     Reason
}

func NewJudge(rules Rules) *Judge { return &Judge{rules: rules} }

func (j *Judge) Decide(now time.Time, reading Reading) Reason {
	reason := j.reason(now, reading)
	j.lending = reason == Lending
	return reason
}

func (j *Judge) reason(now time.Time, reading Reading) Reason {
	if j.rules.IdleAfter > 0 {
		j.note(now, reading)
	}
	switch {
	case reading.Asked:
		return Asked
	case j.rules.IdleAfter <= 0:
		return Lending
	case !reading.Failed && !reading.Known:
		return Starting
	case now.Sub(j.lastUse) < j.rules.IdleAfter:
		return j.use
	case !j.lending && reading.AvailableBytes < reading.NeededBytes:
		return MemoryLow
	default:
		return Lending
	}
}

func (j *Judge) note(now time.Time, reading Reading) {
	used, why := now.Add(-reading.Idle), InUse
	switch {
	case reading.Failed:
		used, why = now, Unreadable
	case !reading.Known:
		return
	case reading.Idle < j.rules.IdleAfter:
	case reading.MemoryCritical:
		used, why = now, MemoryLow
	case reading.OtherCPUPercent >= j.rules.BusyCPUPercent:
		used, why = now, Busy
	}
	if used.After(j.lastUse) {
		j.lastUse, j.use = used, why
	}
}
