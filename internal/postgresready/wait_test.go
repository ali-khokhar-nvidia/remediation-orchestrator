// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgresready

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestRunOneShotIsSilent(t *testing.T) {
	var output bytes.Buffer
	conn := &testConnection{value: 1}
	if err := run(t.Context(), "postgres://localhost/db", Options{Timeout: time.Second}, &output, func(context.Context, *pgx.ConnConfig) (connection, error) {
		return conn, nil
	}); err != nil || output.Len() != 0 || !conn.closed {
		t.Fatalf("one-shot error = %v, output = %q, closed = %v", err, output.String(), conn.closed)
	}
}

func TestWaitRetriesUntilAuthenticatedSelectSucceeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		var output bytes.Buffer
		var connections []*testConnection
		err := run(t.Context(), "postgres://ready:private-password@localhost/db", Options{
			Timeout: 3 * time.Second, Wait: 20 * time.Second, Interval: 2 * time.Second,
		}, &output, func(ctx context.Context, _ *pgx.ConnConfig) (connection, error) {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != 3*time.Second {
				t.Fatalf("attempt deadline = %v, want 3s remaining", deadline)
			}
			conn := &testConnection{value: 1}
			if len(connections) < 2 {
				conn.queryErr = errors.New("private-password")
			}
			connections = append(connections, conn)
			return conn, nil
		})
		const want = "Waiting for authenticated PostgreSQL access (attempt 1)\nWaiting for authenticated PostgreSQL access (attempt 2)\nPostgreSQL authenticated SELECT 1 ready\n"
		if err != nil || output.String() != want || time.Since(started) != 4*time.Second {
			t.Fatalf("error = %v, output = %q, elapsed = %v", err, output.String(), time.Since(started))
		}
		if len(connections) != 3 {
			t.Fatalf("attempts = %d, want 3", len(connections))
		}
		for _, conn := range connections {
			if !conn.closed {
				t.Fatal("attempt left its connection open")
			}
		}
	})
}

func TestWaitBoundsAttemptsAndFinalPause(t *testing.T) {
	for _, tc := range []struct {
		name     string
		options  Options
		block    bool
		budgets  []time.Duration
		identity string
	}{
		{name: "per attempt", options: Options{Timeout: 2 * time.Second, Wait: 8 * time.Second, Interval: time.Second}, block: true, budgets: []time.Duration{2 * time.Second, 2 * time.Second, 2 * time.Second}, identity: "?/? key ?"},
		{name: "clipped last attempt", options: Options{Timeout: 3 * time.Second, Wait: 5 * time.Second, Interval: time.Second}, block: true, budgets: []time.Duration{3 * time.Second, time.Second}, identity: "?/? key ?"},
		{name: "clipped pause", options: Options{Timeout: time.Second, Wait: 2 * time.Second, Interval: 10 * time.Second, SecretNamespace: "test-ns", SecretName: "database", SecretKey: "uri"}, budgets: []time.Duration{time.Second}, identity: "test-ns/database key uri"},
		{name: "fractional budget", options: Options{Timeout: time.Second, Wait: time.Second / 2, Interval: time.Second}, block: true, budgets: []time.Duration{time.Second / 2}, identity: "?/? key ?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				var output bytes.Buffer
				var budgets []time.Duration
				err := run(t.Context(), "postgres://ready:private-password@localhost/db", tc.options, &output, func(ctx context.Context, _ *pgx.ConnConfig) (connection, error) {
					deadline, ok := ctx.Deadline()
					if !ok {
						t.Fatal("missing attempt deadline")
					}
					budgets = append(budgets, time.Until(deadline))
					if tc.block {
						<-ctx.Done()
					}
					return nil, errors.New("private-password")
				})
				if elapsed := time.Since(started); elapsed != tc.options.Wait {
					t.Fatalf("elapsed = %v, want %v", elapsed, tc.options.Wait)
				}
				if len(budgets) != len(tc.budgets) {
					t.Fatalf("attempt budgets = %v, want %v", budgets, tc.budgets)
				}
				for i, budget := range budgets {
					if budget != tc.budgets[i] {
						t.Fatalf("attempt budgets = %v, want %v", budgets, tc.budgets)
					}
				}
				want := fmt.Sprintf("PostgreSQL authenticated SELECT 1 did not succeed within %gs (readiness.timeoutSeconds); check Secret %s: its credentials, the database it names and any TLS files the connection string references", tc.options.Wait.Seconds(), tc.identity)
				if err == nil || err.Error() != want || strings.Contains(output.String(), "private-password") {
					t.Fatalf("error = %v, output = %q; want exact safe deadline diagnostic", err, output.String())
				}
				if count := strings.Count(output.String(), "Waiting for authenticated PostgreSQL access"); count != len(tc.budgets) {
					t.Fatalf("progress lines = %d, want %d", count, len(tc.budgets))
				}
			})
		})
	}
}

func TestWaitAcceptsSuccessfulProbeAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		var output bytes.Buffer
		conn := &testConnection{value: 1, waitForCloseDeadline: true}
		err := run(t.Context(), "postgres://localhost/db", Options{
			Timeout: 10 * time.Second, Wait: time.Second, Interval: time.Second,
		}, &output, func(context.Context, *pgx.ConnConfig) (connection, error) {
			return conn, nil
		})
		if err != nil || output.String() != "PostgreSQL authenticated SELECT 1 ready\n" || !conn.closed || time.Since(started) != time.Second {
			t.Fatalf("deadline-boundary error = %v, output = %q, closed = %v, elapsed = %v", err, output.String(), conn.closed, time.Since(started))
		}
	})
}

func TestWaitCancellationDuringProbeAndPause(t *testing.T) {
	for _, phase := range []string{"connect", "query", "pause"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				started := time.Now()
				conn := &testConnection{waitForCancellation: true}
				calls := 0
				done := make(chan error, 1)
				go func() {
					done <- run(ctx, "postgres://ready:private-password@localhost/db", Options{
						Timeout: time.Minute, Wait: time.Hour, Interval: time.Minute,
					}, io.Discard, func(ctx context.Context, _ *pgx.ConnConfig) (connection, error) {
						calls++
						switch phase {
						case "connect":
							<-ctx.Done()
							return nil, ctx.Err()
						case "query":
							return conn, nil
						default:
							return nil, errors.New("private-password")
						}
					})
				}()
				synctest.Wait()
				if calls != 1 {
					t.Fatalf("attempts before cancellation = %d, want 1", calls)
				}
				cancel()
				synctest.Wait()
				if err := <-done; err == nil || err.Error() != "PostgreSQL readiness canceled" || time.Since(started) != 0 {
					t.Fatalf("cancellation error = %v, elapsed = %v", err, time.Since(started))
				}
				if phase == "query" && !conn.closed {
					t.Fatal("cancellation did not close query connection")
				}
			})
		})
	}
}

func TestRunRejectsInvalidTimeBudgetsBeforeConnecting(t *testing.T) {
	for _, options := range []Options{
		{},
		{Timeout: -time.Second},
		{Timeout: time.Second, Wait: -time.Second},
		{Timeout: time.Second, Interval: time.Second},
		{Timeout: time.Second, Wait: time.Second},
		{Timeout: time.Second, Wait: time.Second, Interval: -time.Second},
	} {
		err := run(t.Context(), "postgres://ready:private-password@localhost/db", options, io.Discard, func(context.Context, *pgx.ConnConfig) (connection, error) {
			t.Fatal("connected with invalid time budgets")
			return nil, nil
		})
		if err == nil || err.Error() != "invalid PostgreSQL readiness time budgets" {
			t.Fatalf("invalid time budgets error = %v", err)
		}
	}
}
