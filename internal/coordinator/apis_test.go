package coordinator

import (
	"testing"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

func TestOnlyWorkersWhoseEngineAnswersGetResponses(t *testing.T) {
	ready, starting := tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY, tesserav1.RuntimeHealth_RUNTIME_HEALTH_STARTING
	newer := []tesserav1.API{tesserav1.API_API_UNSPECIFIED, tesserav1.API_API_CHAT, tesserav1.API_API_MESSAGES, tesserav1.API_API_COUNT_TOKENS, tesserav1.API_API_RESPONSES}
	older := newer[:4]
	worker := func(health tesserav1.RuntimeHealth, digest string, apis []tesserav1.API) *member {
		current := &member{}
		current.status = &tesserav1.WorkerStatus{Health: health, Apis: apis, Models: []*tesserav1.Model{{Sha256: digest}}}
		return current
	}
	for name, test := range map[string]struct {
		workers   []*member
		responses bool
		chat      bool
	}{
		"an engine that answers":                       {[]*member{worker(ready, "m", newer)}, true, true},
		"an engine without the route":                  {[]*member{worker(ready, "m", older)}, false, true},
		"a Tessera worker from before the list":        {[]*member{worker(ready, "m", nil)}, false, true},
		"a worker still starting":                      {[]*member{worker(starting, "m", nil)}, true, true},
		"one of two workers answers":                   {[]*member{worker(ready, "m", older), worker(ready, "m", newer)}, true, true},
		"the only answering worker serves other files": {[]*member{worker(ready, "m", older), worker(ready, "other", newer)}, false, true},
		"no worker serves the model yet":               {nil, true, true},
	} {
		known := &membership{members: map[workerID]*member{}}
		for i, current := range test.workers {
			known.members[workerID(rune('a'+i))] = current
		}
		if got := known.answer("m", tesserav1.API_API_RESPONSES); got != test.responses {
			t.Errorf("%s: Responses allowed %v", name, got)
		}
		if got := known.answer("m", tesserav1.API_API_CHAT); got != test.chat {
			t.Errorf("%s: chat allowed %v", name, got)
		}
	}
}
