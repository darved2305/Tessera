package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/config"
)

func showStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("status", &cfg, stderr)
	flags.StringVar(&cfg.Status.Coordinator, "coordinator", cfg.Status.Coordinator, "coordinator `address`")
	flags.StringVar(&cfg.Status.TokenFile, "token-file", cfg.Status.TokenFile, "admin token `file` from the coordinator")
	asJSON := flags.Bool("json", false, "print JSON")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	return askCluster(ctx, cfg.Status, func(ctx context.Context, cluster tesserav1.ClusterServiceClient) error {
		listed, err := cluster.ListWorkers(ctx, &tesserav1.ListWorkersRequest{})
		if err != nil {
			return fmt.Errorf("list workers at %s: %w", cfg.Status.Coordinator, err)
		}
		if *asJSON {
			return printJSON(stdout, listed)
		}
		return printWorkers(stdout, listed.Workers)
	})
}

func askCluster(ctx context.Context, cfg config.Status, ask func(context.Context, tesserav1.ClusterServiceClient) error) error {
	if cfg.TimeoutMS <= 0 {
		return errors.New("status timeout_ms must be positive")
	}
	token, err := findToken(cfg.TokenFile, access.AdminTokenFile)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, config.Milliseconds(cfg.TimeoutMS))
	defer cancel()
	connection, err := grpc.NewClient(cfg.Coordinator, token.DialOptions()...)
	if err != nil {
		return fmt.Errorf("connect to coordinator: %w", err)
	}
	defer connection.Close()
	return ask(ctx, tesserav1.NewClusterServiceClient(connection))
}

func printJSON(w io.Writer, message proto.Message) error {
	encoded, err := protojson.MarshalOptions{Multiline: true, EmitUnpopulated: true}.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode reply: %w", err)
	}
	_, err = fmt.Fprintln(w, string(encoded))
	return err
}

func printWorkers(w io.Writer, workers []*tesserav1.Worker) error {
	if len(workers) == 0 {
		_, err := fmt.Fprintln(w, "No workers have joined.")
		return err
	}
	var text strings.Builder
	table := tabwriter.NewWriter(&text, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "WORKER\tSESSION\tRUNTIME\tSLOTS\tHEARTBEAT\tBACKEND\tMEMORY\tMODELS")
	for _, worker := range workers {
		status := worker.GetStatus()
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s ago\t%s\t%s\t%s\n",
			worker.WorkerId,
			enumName(worker.State.String(), "SESSION_STATE_"),
			describeRuntime(worker),
			describeSlots(worker),
			(time.Duration(worker.LastHeartbeatAgeMs) * time.Millisecond).Round(100*time.Millisecond),
			describeBackend(worker),
			describeMemory(worker),
			describeModels(status.GetModels()),
		)
	}
	if err := table.Flush(); err != nil {
		return err
	}

	hosts := make(map[string]int)
	available, simulated := 0, 0
	fmt.Fprintln(&text)
	for _, worker := range workers {
		hardware := worker.GetHardware()
		hosts[hardware.GetHostname()]++
		if worker.Available {
			available++
		}
		if worker.Simulated {
			simulated++
		}
		fmt.Fprintf(&text, "%s: %s, %d cores, %s %s on %s\n", worker.WorkerId, hardware.GetCpuModel(),
			hardware.GetLogicalCores(), hardware.GetOs(), hardware.GetOsVersion(), hardware.GetHostname())
		if detail := worker.GetStatus().GetHealthDetail(); detail != "" {
			fmt.Fprintf(&text, "  %s\n", strings.ReplaceAll(detail, "\n", " "))
		}
		if leaving := describeEndTime(worker, time.Now()); leaving != "" {
			fmt.Fprintf(&text, "  %s\n", leaving)
		}
		if worker.GetStatus().GetSavesConversations() {
			fmt.Fprintln(&text, "  keeps recent conversations on its disk")
		}
		for _, model := range worker.UnapprovedModels {
			fmt.Fprintf(&text, "  gets no requests for %s, the model is not approved\n", model)
		}
	}
	fmt.Fprintf(&text, "\n%s, %d available, %d simulated, on %s.\n",
		plural(len(workers), "worker"), available, simulated, plural(len(hosts), "host"))
	_, err := io.WriteString(w, printable(text.String()))
	return err
}

func describeEndTime(worker *tesserav1.Worker, now time.Time) string {
	status := worker.GetStatus()
	if !reporting(worker) || status.LeavesInMs == nil {
		return ""
	}
	remaining := status.GetLeavesInMs() - min(status.GetLeavesInMs(), worker.LastHeartbeatAgeMs)
	left := time.Duration(min(remaining, uint64(math.MaxInt64/int64(time.Millisecond)))) * time.Millisecond
	if left <= 0 {
		return "leaving now, its owner's end time was reached"
	}
	return fmt.Sprintf("leaves in %s, at %s", left.Round(time.Second), now.Add(left).Format("15:04:05"))
}

func enumName(name, prefix string) string {
	return strings.ToLower(strings.TrimPrefix(name, prefix))
}

func reporting(worker *tesserav1.Worker) bool {
	return worker.State == tesserav1.SessionState_SESSION_STATE_CONNECTED ||
		worker.State == tesserav1.SessionState_SESSION_STATE_DRAINING
}

func describeRuntime(worker *tesserav1.Worker) string {
	if !reporting(worker) {
		return "unknown"
	}
	return enumName(worker.GetStatus().GetHealth().String(), "RUNTIME_HEALTH_")
}

func describeSlots(worker *tesserav1.Worker) string {
	status := worker.GetStatus()
	switch {
	case !reporting(worker):
		return "unknown"
	case status.GetPaused():
		return "paused"
	case status.GetTotalSlots() == 0:
		return "0"
	case status.GetRestSlots() > 0:
		return fmt.Sprintf("%d of %d free, %d kept for conversations", max(int(status.TotalSlots)-int(worker.ReservedSlots), 0), status.TotalSlots, status.RestSlots)
	default:
		return fmt.Sprintf("%d of %d free", max(int(status.TotalSlots)-int(worker.ReservedSlots), 0), status.TotalSlots)
	}
}

func describeBackend(worker *tesserav1.Worker) string {
	if worker.Simulated {
		return "simulated"
	}
	return worker.GetRuntime().GetBackend()
}

func describeMemory(worker *tesserav1.Worker) string {
	total := gibibytes(worker.GetHardware().GetMemoryBytes())
	if !reporting(worker) || worker.GetStatus().AvailableMemoryBytes == nil {
		return total
	}
	return gibibytes(worker.Status.GetAvailableMemoryBytes()) + " free of " + total
}

func describeModels(models []*tesserav1.Model) string {
	if len(models) == 0 {
		return "none"
	}
	names := make([]string, 0, len(models))
	for _, model := range models {
		names = append(names, fmt.Sprintf("%s@%s", model.Name, model.Sha256[:min(8, len(model.Sha256))]))
	}
	return strings.Join(names, ", ")
}

func plural(count int, noun string) string {
	if count == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", count, noun)
}
