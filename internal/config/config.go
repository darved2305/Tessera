package config

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"time"
)

const (
	DefaultAddress    = "127.0.0.1:7420"
	DefaultAPIAddress = "127.0.0.1:7421"
)

type Config struct {
	LogLevel  string `json:"log_level"`
	LogFormat string `json:"log_format"`
	Engine    Engine `json:"engine"`
	Serve     Serve  `json:"serve"`
	Join      Join   `json:"join"`
	Status    Status `json:"status"`
	Memory    Memory `json:"memory"`
	Batch     Batch  `json:"batch"`
}

type Batch struct {
	API         string `json:"api"`
	APIKeyFile  string `json:"api_key_file"`
	Deadline    string `json:"deadline"`
	Concurrency int    `json:"concurrency"`
	RetryBaseMS int    `json:"retry_base_ms"`
	RetryMaxMS  int    `json:"retry_max_ms"`
	MinShared   int    `json:"group_min_shared_bytes"`
	QueueMS     int    `json:"queue_limit_ms"`
}

type Serve struct {
	Listen                string `json:"listen"`
	StateDirectory        string `json:"state_directory"`
	SharedWorkerToken     bool   `json:"allow_shared_worker_token"`
	HeartbeatIntervalMS   int    `json:"heartbeat_interval_ms"`
	LeaseTimeoutMS        int    `json:"lease_timeout_ms"`
	RetentionMS           int    `json:"retention_ms"`
	RegistrationTimeoutMS int    `json:"registration_timeout_ms"`
	ShutdownTimeoutMS     int    `json:"shutdown_timeout_ms"`
	MaxWorkers            int    `json:"max_workers"`
	MaxQueue              int    `json:"max_queue"`
	MaxAttempts           int    `json:"max_attempts"`
	Policy                string `json:"policy"`
	LearningWindow        int    `json:"learning_window"`
	QueueTimeoutMS        int    `json:"queue_timeout_ms"`
	MaxHeadStartMS        int    `json:"max_head_start_ms"`
	MaxHoldMS             int    `json:"max_hold_ms"`
	OfferTimeoutMS        int    `json:"offer_timeout_ms"`
	KeptTurns             int    `json:"kept_turns"`
	RereadTokens          int    `json:"explain_reread_tokens"`
	API                   API    `json:"api"`
	Jobs                  Jobs   `json:"saved_batches"`
}

type Jobs struct {
	MaxInputMB      int `json:"max_input_mb"`
	MaxStoredMB     int `json:"max_stored_mb"`
	KeepHours       int `json:"keep_hours"`
	GiveUpHours     int `json:"give_up_hours"`
	MaxTries        int `json:"max_tries"`
	RetryBaseMS     int `json:"retry_base_ms"`
	RetryMaxMS      int `json:"retry_max_ms"`
	CheckIntervalMS int `json:"check_interval_ms"`
	GroupMinShared  int `json:"group_min_shared_bytes"`
	GroupHoldMS     int `json:"group_hold_ms"`
	GroupWarmMS     int `json:"group_warm_ms"`
}

type API struct {
	Listen           string `json:"listen"`
	CertificateFile  string `json:"certificate_file"`
	KeyFile          string `json:"key_file"`
	RequestTimeoutMS int    `json:"request_timeout_ms"`
	WriteTimeoutMS   int    `json:"write_timeout_ms"`
	MaxOutputTokens  int    `json:"max_output_tokens"`
	MaxMessages      int    `json:"max_messages"`
	HeaderTimeoutMS  int    `json:"header_timeout_ms"`
	IdleTimeoutMS    int    `json:"idle_timeout_ms"`
	ResultMB         int    `json:"kept_results_mb"`
	ResultMinutes    int    `json:"kept_results_minutes"`
}

type Join struct {
	Coordinator           string `json:"coordinator"`
	TokenFile             string `json:"token_file"`
	WorkerID              string `json:"worker_id"`
	StateDirectory        string `json:"state_directory"`
	RegistrationTimeoutMS int    `json:"registration_timeout_ms"`
	DuplicateTimeoutMS    int    `json:"duplicate_timeout_ms"`
	RetryBaseMS           int    `json:"retry_base_ms"`
	RetryMaxMS            int    `json:"retry_max_ms"`
	DrainTimeoutMS        int    `json:"drain_timeout_ms"`
	StableEngineMS        int    `json:"stable_engine_ms"`
	CalibrationWords      int    `json:"calibration_prompt_words"`
	CalibrationTokens     int    `json:"calibration_output_tokens"`
	CalibrationTimeoutMS  int    `json:"calibration_timeout_ms"`
	CalibrationTargetMS   int    `json:"calibration_target_ms"`
	LearningWindow        int    `json:"learning_window"`
	SimulatedPromptRate   int    `json:"simulated_prompt_tokens_per_second"`
	SimulatedOutputRate   int    `json:"simulated_output_tokens_per_second"`
	Until                 string `json:"until"`

	Lending Lending `json:"lending"`
}

type Lending struct {
	IdleAfterMS     int `json:"idle_after_ms"`
	BusyCPUPercent  int `json:"busy_cpu_percent"`
	CheckIntervalMS int `json:"check_interval_ms"`
	InputIntervalMS int `json:"input_interval_ms"`
	CPUWindowMS     int `json:"cpu_window_ms"`
	FinishTimeoutMS int `json:"finish_timeout_ms"`
	QuietTimeoutMS  int `json:"quiet_timeout_ms"`
	PauseWaitMS     int `json:"pause_wait_ms"`
}

type Memory struct {
	Enabled           bool `json:"enabled"`
	LimitMB           int  `json:"limit_mb"`
	HourlyWriteMB     int  `json:"hourly_write_mb"`
	MinFreeMB         int  `json:"min_free_mb"`
	MaxAgeMinutes     int  `json:"max_age_minutes"`
	MinSavingMS       int  `json:"min_saving_ms"`
	TransferTimeoutMS int  `json:"transfer_timeout_ms"`
}

type Status struct {
	Coordinator string `json:"coordinator"`
	TokenFile   string `json:"token_file"`
	TimeoutMS   int    `json:"timeout_ms"`
}

type Engine struct {
	Binary            string `json:"binary"`
	Model             string `json:"model"`
	ModelSHA256       string `json:"model_sha256"`
	ContextPerSlot    int    `json:"context_per_slot"`
	Slots             int    `json:"slots"`
	RestSlots         int    `json:"rest_slots"`
	CacheRAMMB        int    `json:"cache_ram_mb"`
	GPULayers         string `json:"gpu_layers"`
	StartupTimeoutMS  int    `json:"startup_timeout_ms"`
	StopTimeoutMS     int    `json:"stop_timeout_ms"`
	DiscoverTimeoutMS int    `json:"discover_timeout_ms"`
	ProbeIntervalMS   int    `json:"probe_interval_ms"`
	ProbeTimeoutMS    int    `json:"probe_timeout_ms"`
	SlotDirectory     string `json:"-"`
	MaxFailedProbes   int    `json:"max_failed_probes"`
}

func (e Engine) EngineSlots() int { return e.Slots + e.RestSlots }

func Default() Config {
	return Config{
		LogLevel:  "info",
		LogFormat: "text",
		Engine: Engine{
			Binary:            "llama-server",
			ContextPerSlot:    4096,
			Slots:             1,
			CacheRAMMB:        1024,
			GPULayers:         "all",
			StartupTimeoutMS:  60_000,
			StopTimeoutMS:     5_000,
			DiscoverTimeoutMS: 30_000,
			ProbeIntervalMS:   1_000,
			ProbeTimeoutMS:    2_000,
			MaxFailedProbes:   5,
		},
		Serve: Serve{
			Listen:                DefaultAddress,
			HeartbeatIntervalMS:   2_000,
			LeaseTimeoutMS:        6_000,
			RetentionMS:           600_000,
			RegistrationTimeoutMS: 5_000,
			ShutdownTimeoutMS:     5_000,
			MaxWorkers:            256,
			MaxQueue:              100,
			MaxAttempts:           3,
			Policy:                "fastest_finish",
			LearningWindow:        20,
			QueueTimeoutMS:        300_000,
			MaxHeadStartMS:        20_000,
			MaxHoldMS:             60_000,
			OfferTimeoutMS:        1_000,
			KeptTurns:             256,
			RereadTokens:          256,
			API: API{
				Listen:           DefaultAPIAddress,
				RequestTimeoutMS: 300_000,
				WriteTimeoutMS:   30_000,
				MaxOutputTokens:  4_096,
				MaxMessages:      1_024,
				HeaderTimeoutMS:  10_000,
				IdleTimeoutMS:    120_000,
				ResultMB:         64,
				ResultMinutes:    1_440,
			},
			Jobs: Jobs{
				MaxInputMB:      64,
				MaxStoredMB:     4_096,
				KeepHours:       168,
				GiveUpHours:     168,
				MaxTries:        5,
				RetryBaseMS:     250,
				RetryMaxMS:      10_000,
				CheckIntervalMS: 200,
				GroupMinShared:  1_024,
				GroupHoldMS:     30_000,
				GroupWarmMS:     60_000,
			},
		},
		Join: Join{
			Coordinator:           DefaultAddress,
			RegistrationTimeoutMS: 10_000,
			DuplicateTimeoutMS:    30_000,
			RetryBaseMS:           250,
			RetryMaxMS:            10_000,
			DrainTimeoutMS:        30_000,
			StableEngineMS:        60_000,
			CalibrationWords:      200,
			CalibrationTokens:     24,
			CalibrationTimeoutMS:  10_000,
			CalibrationTargetMS:   1_000,
			LearningWindow:        20,
			SimulatedPromptRate:   1_000,
			SimulatedOutputRate:   50,
			Lending: Lending{
				BusyCPUPercent:  25,
				CheckIntervalMS: 100,
				InputIntervalMS: 500,
				CPUWindowMS:     5_000,
				FinishTimeoutMS: 3_000,
				QuietTimeoutMS:  250,
				PauseWaitMS:     20_000,
			},
		},
		Memory: Memory{
			Enabled:           true,
			LimitMB:           4_096,
			HourlyWriteMB:     8_192,
			MinFreeMB:         20_480,
			MaxAgeMinutes:     1_440,
			MinSavingMS:       250,
			TransferTimeoutMS: 10_000,
		},
		Status: Status{Coordinator: DefaultAddress, TimeoutMS: 5_000},
		Batch:  Batch{API: "http://" + DefaultAPIAddress, RetryBaseMS: 250, RetryMaxMS: 10_000, MinShared: 1_024, QueueMS: 250},
	}
}

func (c *Config) LoadFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open config: %w", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(c); err != nil {
		return fmt.Errorf("decode config %s: %w", path, err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("decode config %s: unexpected data after the configuration object", path)
	}
	return nil
}

func (c Config) Logger(w io.Writer) (*slog.Logger, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(c.LogLevel)); err != nil {
		return nil, fmt.Errorf("log_level: %w", err)
	}
	options := &slog.HandlerOptions{Level: level}
	switch c.LogFormat {
	case "text":
		return slog.New(slog.NewTextHandler(w, options)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, options)), nil
	default:
		return nil, fmt.Errorf("log_format %q must be text or json", c.LogFormat)
	}
}

func (e Engine) Validate() error {
	if e.Binary == "" {
		return errors.New("engine binary is required")
	}
	if e.Model == "" {
		return errors.New("a model is required, pass --model or set engine.model")
	}
	info, err := os.Stat(e.Model)
	if err != nil {
		return fmt.Errorf("engine model: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("engine model %s is not a regular file", e.Model)
	}
	if e.ModelSHA256 != "" {
		digest, err := hex.DecodeString(e.ModelSHA256)
		if err != nil || len(digest) != 32 || strings.ToLower(e.ModelSHA256) != e.ModelSHA256 {
			return errors.New("engine model_sha256 must be 64 lowercase hexadecimal characters")
		}
	}
	if e.ContextPerSlot < 256 || e.ContextPerSlot > 1<<20 {
		return fmt.Errorf("engine context_per_slot %d is outside 256 to %d", e.ContextPerSlot, 1<<20)
	}
	if e.Slots < 1 || e.Slots > 64 {
		return fmt.Errorf("engine slots %d is outside 1 to 64", e.Slots)
	}
	if e.CacheRAMMB < 0 || e.CacheRAMMB > 1<<20 {
		return fmt.Errorf("engine cache_ram_mb %d is outside 0 to %d", e.CacheRAMMB, 1<<20)
	}
	if e.RestSlots < 0 || e.Slots+e.RestSlots > 64 {
		return fmt.Errorf("engine rest_slots %d must be at least 0 and leave slots and rest_slots at most 64 together", e.RestSlots)
	}
	return positive(map[string]int{
		"engine startup_timeout_ms":  e.StartupTimeoutMS,
		"engine stop_timeout_ms":     e.StopTimeoutMS,
		"engine discover_timeout_ms": e.DiscoverTimeoutMS,
		"engine probe_interval_ms":   e.ProbeIntervalMS,
		"engine probe_timeout_ms":    e.ProbeTimeoutMS,
		"engine max_failed_probes":   e.MaxFailedProbes,
	})
}

func (j Join) Validate() error {
	if err := positive(map[string]int{
		"join registration_timeout_ms":   j.RegistrationTimeoutMS,
		"join duplicate_timeout_ms":      j.DuplicateTimeoutMS,
		"join retry_base_ms":             j.RetryBaseMS,
		"join drain_timeout_ms":          j.DrainTimeoutMS,
		"join stable_engine_ms":          j.StableEngineMS,
		"join calibration_prompt_words":  j.CalibrationWords,
		"join calibration_output_tokens": j.CalibrationTokens,
		"join calibration_timeout_ms":    j.CalibrationTimeoutMS,
		"join calibration_target_ms":     j.CalibrationTargetMS,
		"join learning_window":           j.LearningWindow,
	}); err != nil {
		return err
	}
	if j.RetryMaxMS < j.RetryBaseMS {
		return errors.New("join retry_max_ms must be at least retry_base_ms")
	}
	return j.Lending.validate()
}

func (l Lending) validate() error {
	if l.IdleAfterMS < 0 {
		return errors.New("join lending idle_after_ms must not be negative")
	}
	if l.BusyCPUPercent > 100 {
		return errors.New("join lending busy_cpu_percent must be at most 100")
	}
	if l.CPUWindowMS > 0 && l.CPUWindowMS < 1_000 {
		return errors.New("join lending cpu_window_ms must be at least 1000")
	}
	return positive(map[string]int{
		"join lending busy_cpu_percent":  l.BusyCPUPercent,
		"join lending check_interval_ms": l.CheckIntervalMS,
		"join lending input_interval_ms": l.InputIntervalMS,
		"join lending cpu_window_ms":     l.CPUWindowMS,
		"join lending finish_timeout_ms": l.FinishTimeoutMS,
		"join lending quiet_timeout_ms":  l.QuietTimeoutMS,
		"join lending pause_wait_ms":     l.PauseWaitMS,
	})
}

func (s Serve) Validate() error {
	if s.Jobs.RetryMaxMS < s.Jobs.RetryBaseMS {
		return errors.New("serve saved_batches retry_max_ms must be at least retry_base_ms")
	}
	if s.Jobs.GroupMinShared < 0 {
		return errors.New("serve saved_batches group_min_shared_bytes must be 0, which turns grouping off, or more")
	}
	return positive(map[string]int{
		"serve saved_batches max_input_mb":      s.Jobs.MaxInputMB,
		"serve saved_batches max_stored_mb":     s.Jobs.MaxStoredMB,
		"serve saved_batches keep_hours":        s.Jobs.KeepHours,
		"serve saved_batches give_up_hours":     s.Jobs.GiveUpHours,
		"serve saved_batches max_tries":         s.Jobs.MaxTries,
		"serve saved_batches retry_base_ms":     s.Jobs.RetryBaseMS,
		"serve saved_batches check_interval_ms": s.Jobs.CheckIntervalMS,
		"serve saved_batches group_hold_ms":     s.Jobs.GroupHoldMS,
		"serve saved_batches group_warm_ms":     s.Jobs.GroupWarmMS,
		"serve registration_timeout_ms":         s.RegistrationTimeoutMS,
		"serve shutdown_timeout_ms":             s.ShutdownTimeoutMS,
		"serve queue_timeout_ms":                s.QueueTimeoutMS,
		"serve offer_timeout_ms":                s.OfferTimeoutMS,
		"serve api request_timeout_ms":          s.API.RequestTimeoutMS,
		"serve api write_timeout_ms":            s.API.WriteTimeoutMS,
		"serve api max_output_tokens":           s.API.MaxOutputTokens,
		"serve api max_messages":                s.API.MaxMessages,
		"serve api header_timeout_ms":           s.API.HeaderTimeoutMS,
		"serve api idle_timeout_ms":             s.API.IdleTimeoutMS,
		"serve api kept_results_mb":             s.API.ResultMB,
		"serve api kept_results_minutes":        s.API.ResultMinutes,
	})
}

func positive(settings map[string]int) error {
	for _, name := range slices.Sorted(maps.Keys(settings)) {
		if settings[name] <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	return nil
}

func Milliseconds(value int) time.Duration {
	return time.Duration(value) * time.Millisecond
}
