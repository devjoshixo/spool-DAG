package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"text/tabwriter"
	"time"

	"spool"
)

func main() {
	tmpDir, err := os.MkdirTemp("", "spool-demo-*")
	if err != nil {
		log.Fatalf("mkdtemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	store, err := spool.OpenSQLite(filepath.Join(tmpDir, "spool.db"))
	if err != nil {
		log.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	eng := spool.NewEngine(spool.WithStore(store))
	mustRegister(eng, "charge_card", func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		time.Sleep(25 * time.Millisecond)
		return json.RawMessage(`{"tx_id":"tx_901","charged":true}`), nil
	})
	mustRegister(eng, "reserve_stock", func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		time.Sleep(50 * time.Millisecond)
		return json.RawMessage(`{"reservation_id":"res_44"}`), nil
	})
	mustRegister(eng, "send_email", func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		time.Sleep(50 * time.Millisecond)
		return json.RawMessage(`{"message_id":"msg_77"}`), nil
	})
	mustRegister(eng, "ship_order", func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		time.Sleep(20 * time.Millisecond)
		return json.RawMessage(`{"tracking":"TRK-2026"}`), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wf := spool.Workflow{
		Steps: []spool.Step{
			{ID: "charge", Handler: "charge_card"},
			{ID: "reserve", Handler: "reserve_stock", DependsOn: []string{"charge"}},
			{ID: "email", Handler: "send_email", DependsOn: []string{"charge"}},
			{ID: "ship", Handler: "ship_order", DependsOn: []string{"reserve", "email"}},
		},
	}

	wfID, err := eng.Submit(ctx, wf)
	if err != nil {
		log.Fatalf("submit: %v", err)
	}
	runID, err := eng.Trigger(ctx, wfID, json.RawMessage(`{"order_id":"ord_1","amount":1500}`))
	if err != nil {
		log.Fatalf("trigger: %v", err)
	}

	worker := spool.NewWorker(eng, spool.WorkerConfig{
		WorkerID:     "demo-worker-1",
		Concurrency:  2,
		PollInterval: 5 * time.Millisecond,
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = worker.Run(ctx)
	}()

	var run *spool.RunRecord
	for {
		run, err = eng.GetRun(ctx, runID)
		if err != nil {
			log.Fatalf("get run: %v", err)
		}
		if run.Status != spool.WorkflowStatusRunning {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	printRunRecord(wf, run)
	if run.Status != spool.WorkflowStatusCompleted {
		os.Exit(1)
	}
}

func mustRegister(eng *spool.Engine, name string, fn spool.Handler) {
	if err := eng.Register(name, fn); err != nil {
		log.Fatalf("register %q: %v", name, err)
	}
}

func printRunRecord(wf spool.Workflow, run *spool.RunRecord) {
	total := run.CompletedAt.Sub(run.CreatedAt).Round(time.Millisecond)
	fmt.Printf("WorkflowID: %s  RunID: %s  Status: %s  Total Duration: %s\n\n",
		run.WorkflowID, run.RunID, run.Status, total)

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "STEP\tSTATUS\tATTEMPTS\tFENCE\tOUTPUT\tERROR")
	for _, s := range wf.Steps {
		sr := run.Steps[s.ID]
		errText := sr.ErrMsg
		if errText == "" {
			errText = "-"
		}
		outText := string(sr.Output)
		if outText == "" {
			outText = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%s\t%s\n",
			sr.StepID, sr.Status, sr.Attempt, sr.FenceToken, outText, errText,
		)
	}
	if err := tw.Flush(); err != nil {
		log.Printf("flush table: %v", err)
	}
}
