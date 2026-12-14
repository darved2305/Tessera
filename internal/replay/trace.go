package replay

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"strings"
	"time"
)

type Turn struct {
	ID        string    `json:"id"`
	Session   string    `json:"session"`
	AtMS      int64     `json:"at_ms,omitempty"`
	PauseMS   int64     `json:"pause_ms,omitempty"`
	Messages  []Message `json:"messages"`
	MaxTokens int       `json:"max_tokens"`
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type Shape struct {
	Sessions, Turns                int
	Every, Pause                   time.Duration
	SystemWords, TurnWords, Tokens int
}

var words = strings.Fields(`the function returns an error when file path is missing so test fails after change
 check that every caller closes connection before timeout and list value stays sorted then run build again with
 cache disabled to see which module loads first while worker holds lock on queue`)

func text(random *rand.Rand, count int) string {
	chosen := make([]string, count)
	for i := range chosen {
		chosen[i] = words[random.IntN(len(words))]
	}
	return strings.Join(chosen, " ")
}

func Generate(shape Shape, seed uint64) ([]Turn, error) {
	if shape.Sessions < 1 || shape.Turns < 1 || shape.Every < 0 || shape.Pause < 0 || shape.SystemWords < 1 || shape.TurnWords < 1 || shape.Tokens < 1 {
		return nil, errors.New("a trace needs at least one session, turn, word and token, and times that are not negative")
	}
	random := rand.New(rand.NewPCG(seed, 0))
	around := func(mean time.Duration) int64 {
		return int64(math.Round(random.ExpFloat64() * float64(mean.Milliseconds())))
	}
	var turns []Turn
	var at int64
	for session := range shape.Sessions {
		name := fmt.Sprintf("s%03d", session)
		history := []Message{{"system", "You help with code. " + text(random, shape.SystemWords)}}
		for number := range shape.Turns {
			turn := Turn{ID: fmt.Sprintf("%s-t%02d", name, number), Session: name, MaxTokens: shape.Tokens}
			if number == 0 {
				turn.AtMS = at
			} else {
				history = append(history, Message{"assistant", text(random, shape.Tokens)})
				turn.PauseMS = around(shape.Pause)
			}
			history = append(history, Message{"user", "Explain this in detail: " + text(random, shape.TurnWords)})
			turn.Messages = append([]Message(nil), history...)
			turns = append(turns, turn)
		}
		at += around(shape.Every)
	}
	return turns, nil
}

func ReadTrace(input io.Reader) ([]Turn, error) {
	var turns []Turn
	ids, started := map[string]bool{}, map[string]bool{}
	decoder := json.NewDecoder(bufio.NewReader(input))
	decoder.DisallowUnknownFields()
	for {
		var turn Turn
		if err := decoder.Decode(&turn); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("turn %d: %w", len(turns)+1, err)
		}
		switch {
		case turn.ID == "" || turn.Session == "" || len(turn.Messages) == 0 || turn.MaxTokens < 1 || turn.AtMS < 0 || turn.PauseMS < 0:
			return nil, fmt.Errorf("turn %d is incomplete", len(turns)+1)
		case ids[turn.ID]:
			return nil, fmt.Errorf("turn %d repeats the ID %s", len(turns)+1, turn.ID)
		case started[turn.Session] && turn.AtMS != 0, !started[turn.Session] && turn.PauseMS != 0:
			return nil, fmt.Errorf("turn %s: only the first turn of a session has at_ms and only later ones have pause_ms", turn.ID)
		}
		ids[turn.ID], started[turn.Session] = true, true
		turns = append(turns, turn)
	}
	if len(turns) == 0 {
		return nil, errors.New("the trace is empty")
	}
	return turns, nil
}
