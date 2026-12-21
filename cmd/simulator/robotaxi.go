package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/collinsbwl/Fleet-Pulse/internal/kafka"
	fleetpulsev1 "github.com/collinsbwl/Fleet-Pulse/internal/pb/fleetpulse/v1"
	"github.com/collinsbwl/Fleet-Pulse/internal/sim"
)

type runSummary struct {
	ID            string    `json:"run_id"`
	Seed          uint64    `json:"seed"`
	Vehicles      int       `json:"vehicles"`
	Start         time.Time `json:"start_utc"`
	End           time.Time `json:"end_utc_exclusive"`
	ExpectedTicks int       `json:"expected_ticks"`
	Ticks         int       `json:"ticks"`
	Sent          uint64    `json:"sent"`
	Failed        uint64    `json:"failed"`
}

func ridePosition(id string, r sim.RobotaxiReading) *fleetpulsev1.Position {
	return &fleetpulsev1.Position{
		VehicleId: id + "-" + r.ID, EventTime: timestamppb.New(r.Time),
		Lat: r.Lat, Lon: r.Lon, SpeedKph: float32(r.SpeedKph),
		RideState: proto.String(string(r.State)), BatteryPct: proto.Float32(float32(r.BatteryPct)),
	}
}

func runRobotaxi(ctx context.Context, p *kafka.Producer, stats *counters, path string, n int, seed uint64, ticks int) error {
	src, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open ride demand: %w", err)
	}
	defer src.Close()
	if err := os.MkdirAll("tmp", 0755); err != nil {
		return fmt.Errorf("create summary directory: %w", err)
	}
	start := time.Now().UTC()
	run := runSummary{ID: fmt.Sprintf("nyc-%d", start.UnixNano()), Start: start, Seed: seed, Vehicles: n, ExpectedTicks: ticks}
	fleet, err := sim.NewRobotaxiFleet(ctx, src, n, seed, start)
	if err != nil {
		return fmt.Errorf("prepare NYC fleet: %w", err)
	}
	slog.InfoContext(ctx, "NYC replay started", "run_id", run.ID, "expected_ticks", ticks)
	done := func(err error) {
		if err != nil {
			stats.fail(err)
			return
		}
		stats.sent.Add(1)
	}
	// Schedule against the original epoch to avoid accumulating per-batch work time.
	for run.Ticks < ticks && ctx.Err() == nil {
		wait := time.Until(start.Add(time.Duration(run.Ticks) * time.Second))
		if wait > 0 {
			select {
			case <-ctx.Done():
				continue
			case <-time.After(wait):
			}
		}
		for _, r := range fleet.Step() {
			pos := ridePosition(run.ID, r)
			data, err := proto.Marshal(pos)
			if err != nil {
				stats.fail(fmt.Errorf("marshal %s: %w", pos.VehicleId, err))
				continue
			}
			p.Produce(ctx, pos.VehicleId, data, done)
		}
		run.Ticks++
	}
	// Count acknowledgments only after draining pending sends, including on Ctrl-C.
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushTimeout)
	defer cancel()
	flushErr := p.Flush(flushCtx)
	run.End = start.Add(time.Duration(run.Ticks) * time.Second)
	run.Sent, run.Failed = stats.sent.Load(), stats.failed.Load()
	file := filepath.Join("tmp", run.ID+".json")
	data, err := json.MarshalIndent(run, "", "  ")
	if err != nil {
		return fmt.Errorf("encode run summary: %w", err)
	}
	if err := os.WriteFile(file, append(data, '\n'), 0644); err != nil {
		return fmt.Errorf("save run summary: %w", err)
	}
	slog.Info("NYC replay stopped", "summary", file, "ticks", run.Ticks, "sent", run.Sent, "failed", run.Failed)
	if run.Sent != uint64(n)*uint64(run.Ticks) {
		return errors.Join(flushErr, fmt.Errorf("incomplete replay: sent %d of %d readings, last error: %v", run.Sent, n*run.Ticks, stats.lastErr.Load()))
	}
	return flushErr
}
