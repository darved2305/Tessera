package hardware

import (
	"context"
	"errors"
	"time"
)

var errNoActivity = errors.New("keyboard and mouse use cannot be read on Linux, run tessera pause and tessera resume from the screen locker instead")

func ReadIdleTime(context.Context) (time.Duration, error) { return 0, errNoActivity }

func ReadOtherCPU(context.Context, time.Duration, []int) (float64, error) { return 0, errNoActivity }
