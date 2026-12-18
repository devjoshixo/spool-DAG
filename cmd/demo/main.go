package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"text/tabwriter"
	"time"

	"spool"
)

func main() {
	eng := spool.NewEngine()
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

	wf := spool.Workflow{
		ID: "checkout-demo-01",
		Steps: []spool.Step{
			{ID: "charge", Handler: "charge_card", Input: json.RawMessage(`{"order_id":"ord_1","amount":1500}`)},
			{ID: "reserve", Handler: "reserve_stock", DependsOn: []string{"charge"}, Input: json.RawMessage(`{"sku":"SKU-8","qty":1}`)},
			{ID: "email", Handler: "send_email", DependsOn: []string{"charge"}, Input: json.RawMessage(`{"to":"dev@example.com"}`)},
			{ID: "ship", Handler: "ship_order", DependsOn: []string{"reserve", "email"}, Input: json.RawMessage(`{"carrier":"bluedart"}`)},
		},
	}

	res, err := eng.Run(context.Background(), wf)
	printRunResult(wf, res, err)
	if err != nil {
		os.Exit(1)
	}
}

func mustRegister(eng *spool.Engine, name string, fn spool.Handler) {
	if err := eng.Register(name, fn); err != nil {
		log.Fatalf("register %q: %v", name, err)
	}
}

func printRunResult(wf spool.Workflow, res spool.RunResult, runErr error) {
	fmt.Printf("Workflow: %s  Status: %s  Total Duration: %s\n", res.WorkflowID, res.Status, res.Duration.Round(time.Millisecond))
	if runErr != nil {
		fmt.Printf("Error: %v\n", runErr)
	}
	fmt.Println()

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "STEP\tSTATUS\tDURATION\tINPUT\tOUTPUT\tERROR")
	for _, s := range wf.Steps {
		sr := res.Steps[s.ID]
		errText := "-"
		if sr.Err != nil {
			errText = sr.Err.Error()
		}
		outText := string(sr.Output)
		if outText == "" {
			outText = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			sr.StepID,
			sr.Status,
			sr.Duration.Round(time.Millisecond),
			string(sr.Input),
			outText,
			errText,
		)
	}
	if err := tw.Flush(); err != nil {
		log.Printf("flush table: %v", err)
	}
}
