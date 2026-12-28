// SPDX-License-Identifier: Apache-2.0

// Package jepsen implements Jepsen-style adversarial fault-injection tests,
// exact Wing & Gong linearizability checking, mutual-exclusion lease checking,
// and EDN history export for Synod Paxos cells.
package jepsen

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// OpOutcome classifies the completion status of a recorded client operation.
type OpOutcome int

const (
	// OpOk indicates the operation definitely succeeded with the recorded value.
	OpOk OpOutcome = iota
	// OpFail indicates the operation definitely failed without mutating state.
	OpFail
	// OpInfo indicates an indeterminate outcome (such as a timeout or severed
	// TCP connection): a valid linearization may include or omit the effect.
	OpInfo
)

// OpType classifies a register operation against a Synod key.
type OpType int

const (
	// OpRead reads the current register value.
	OpRead OpType = iota
	// OpWrite unconditionally overwrites the register value.
	OpWrite
	// OpCAS atomically updates Expected to Value if and only if current == Expected.
	OpCAS
)

// HistoryOp represents one recorded client invocation and completion interval
// [InvokeNs, CompleteNs] on a single key.
type HistoryOp struct {
	// ID is a unique sequential operation identifier within the history.
	ID int
	// Client identifies the logical worker process that issued the operation.
	Client int
	// Type is OpRead, OpWrite, or OpCAS.
	Type OpType
	// Expected is the precondition value for OpCAS.
	Expected string
	// Value is the written value (OpWrite/OpCAS) or observed value (OpRead).
	Value string
	// Outcome is OpOk, OpFail, or OpInfo.
	Outcome OpOutcome
	// InvokeNs is the monotonic nanosecond offset when the client sent the RPC.
	InvokeNs int64
	// CompleteNs is the monotonic nanosecond offset when the RPC returned.
	CompleteNs int64
	// Note records optional diagnostic context (target node, error text, version).
	Note string
}

// String returns a concise single-line timeline entry describing o.
func (o HistoryOp) String() string {
	kind := "read"
	switch o.Type {
	case OpWrite:
		kind = "write"
	case OpCAS:
		kind = "cas"
	}
	res := "ok"
	switch o.Outcome {
	case OpFail:
		res = "fail"
	case OpInfo:
		res = "info"
	}
	if o.Type == OpCAS {
		return fmt.Sprintf("#%d c%d %s(%q->%q) %s [%d..%d] %s",
			o.ID, o.Client, kind, o.Expected, o.Value, res, o.InvokeNs, o.CompleteNs, o.Note)
	}
	return fmt.Sprintf("#%d c%d %s(%q) %s [%d..%d] %s",
		o.ID, o.Client, kind, o.Value, res, o.InvokeNs, o.CompleteNs, o.Note)
}

// bitset256 represents a fixed 256-bit set for memoizing linearized subsets of
// up to 256 concurrent operations without heap-allocating map keys.
type bitset256 [4]uint64

func (b bitset256) has(i int) bool {
	return (b[i/64] & (uint64(1) << uint(i%64))) != 0
}

func (b bitset256) set(i int) bitset256 {
	b[i/64] |= uint64(1) << uint(i%64)
	return b
}

// CheckLinearizableRegister verifies whether history admits a valid
// linearizable execution of a single register initialized to initialValue.
//
// Parameters:
//   - initialValue: the initial value of the register before any operation.
//   - history: recorded client operations with monotonic [InvokeNs, CompleteNs].
//
// Returns (true, "") when a valid total order respecting real-time precedence
// and register semantics exists, or (false, witness) with the deepest valid
// prefix and conflicting operations when linearizability is violated.
func CheckLinearizableRegister(initialValue string, history []HistoryOp) (bool, string) {
	var ops []HistoryOp
	for _, op := range history {
		if op.Outcome == OpFail {
			continue
		}
		if op.Outcome == OpInfo && op.Type == OpRead {
			continue
		}
		ops = append(ops, op)
	}
	if len(ops) == 0 {
		return true, ""
	}
	if len(ops) > 256 {
		return false, fmt.Sprintf("history length %d exceeds 256-op exact checker capacity; partition test into smaller phases", len(ops))
	}

	sort.Slice(ops, func(i, j int) bool {
		if ops[i].InvokeNs != ops[j].InvokeNs {
			return ops[i].InvokeNs < ops[j].InvokeNs
		}
		return ops[i].ID < ops[j].ID
	})

	n := len(ops)
	type memoKey struct {
		mask bitset256
		val  string
	}
	visited := make(map[memoKey]bool, n*8)
	var bestDepth int
	var bestTrace []HistoryOp

	var dfs func(mask bitset256, val string, trace []HistoryOp) bool
	dfs = func(mask bitset256, val string, trace []HistoryOp) bool {
		if len(trace) > bestDepth {
			bestDepth = len(trace)
			bestTrace = append([]HistoryOp(nil), trace...)
		}

		allOkDone := true
		minComplete := int64(1<<62 - 1)
		for i := 0; i < n; i++ {
			if mask.has(i) {
				continue
			}
			if ops[i].Outcome == OpOk {
				allOkDone = false
				if ops[i].CompleteNs < minComplete {
					minComplete = ops[i].CompleteNs
				}
			}
		}
		if allOkDone {
			return true
		}

		mk := memoKey{mask: mask, val: val}
		if visited[mk] {
			return false
		}
		visited[mk] = true

		for i := 0; i < n; i++ {
			if mask.has(i) {
				continue
			}
			op := ops[i]
			if op.InvokeNs > minComplete {
				continue
			}
			var nextVal string
			var valid bool
			switch op.Type {
			case OpRead:
				valid = (op.Value == val)
				nextVal = val
			case OpWrite:
				valid = true
				nextVal = op.Value
			case OpCAS:
				if op.Expected == val {
					valid = true
					nextVal = op.Value
				} else if op.Outcome == OpInfo {
					continue
				}
			}
			if !valid {
				continue
			}
			if dfs(mask.set(i), nextVal, append(trace, op)) {
				return true
			}
		}
		return false
	}

	if dfs(bitset256{}, initialValue, nil) {
		return true, ""
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "NON-LINEARIZABLE REGISTER HISTORY (initial=%q, deepest valid prefix=%d/%d):\n",
		initialValue, bestDepth, n)
	sb.WriteString("  Deepest linearizable prefix:\n")
	for _, op := range bestTrace {
		fmt.Fprintf(&sb, "    %s\n", op)
	}
	sb.WriteString("  All candidate operations:\n")
	for _, op := range ops {
		fmt.Fprintf(&sb, "    %s\n", op)
	}
	return false, sb.String()
}

// LockLeaseInterval records a granted distributed lock lease observed by a client.
type LockLeaseInterval struct {
	// Holder is the agent ID that received AcquireLock(Success: true).
	Holder string
	// KeyPath is the locked resource path.
	KeyPath string
	// AcquiredDoneNs is the monotonic nanosecond offset when AcquireLock returned Success.
	AcquiredDoneNs int64
	// ReleasedStartNs is the monotonic nanosecond offset when ReleaseLock was
	// invoked (or when the lease TTL definitely expired on wall-clock monotonic time).
	ReleasedStartNs int64
}

// CheckExclusiveLocks verifies that no two distinct agents hold simultaneously
// confirmed active leases [AcquiredDoneNs, ReleasedStartNs) on the same lock.
//
// Parameters:
//   - leases: all confirmed lease intervals across the test run.
//
// Returns (true, "") if mutual exclusion holds, or (false, witness) naming the
// two overlapping lease holders and timestamps.
func CheckExclusiveLocks(leases []LockLeaseInterval) (bool, string) {
	for i := 0; i < len(leases); i++ {
		a := leases[i]
		if a.ReleasedStartNs <= a.AcquiredDoneNs {
			continue
		}
		for j := i + 1; j < len(leases); j++ {
			b := leases[j]
			if a.KeyPath != b.KeyPath || a.Holder == b.Holder || b.ReleasedStartNs <= b.AcquiredDoneNs {
				continue
			}
			// Overlap of [a.AcquiredDoneNs, a.ReleasedStartNs) and [b.AcquiredDoneNs, b.ReleasedStartNs):
			start := a.AcquiredDoneNs
			if b.AcquiredDoneNs > start {
				start = b.AcquiredDoneNs
			}
			end := a.ReleasedStartNs
			if b.ReleasedStartNs < end {
				end = b.ReleasedStartNs
			}
			if start < end {
				return false, fmt.Sprintf(
					"MUTUAL EXCLUSION VIOLATION on %s: holder %s [%d..%d) overlaps holder %s [%d..%d)",
					a.KeyPath, a.Holder, a.AcquiredDoneNs, a.ReleasedStartNs,
					b.Holder, b.AcquiredDoneNs, b.ReleasedStartNs,
				)
			}
		}
	}
	return true, ""
}

// ExportJepsenEDN writes history in Jepsen/Knossos EDN event format into
// Bazel's TEST_UNDECLARED_OUTPUTS_DIR when present (no-op otherwise).
//
// Parameters:
//   - filename: base file name (e.g., "cas_history.edn").
//   - history: recorded operations to serialize as :invoke and completion pairs.
//
// Returns an error only if TEST_UNDECLARED_OUTPUTS_DIR is set and writing fails.
func ExportJepsenEDN(filename string, history []HistoryOp) error {
	outDir := os.Getenv("TEST_UNDECLARED_OUTPUTS_DIR")
	if outDir == "" {
		return nil
	}
	type ednEvent struct {
		ts   int64
		line string
	}
	events := make([]ednEvent, 0, len(history)*2)
	for _, op := range history {
		fn := ":read"
		valExpr := "nil"
		doneValExpr := fmt.Sprintf("%q", op.Value)
		switch op.Type {
		case OpWrite:
			fn = ":write"
			valExpr = fmt.Sprintf("%q", op.Value)
			doneValExpr = valExpr
		case OpCAS:
			fn = ":cas"
			valExpr = fmt.Sprintf("[%q %q]", op.Expected, op.Value)
			doneValExpr = valExpr
		}
		events = append(events, ednEvent{
			ts:   op.InvokeNs,
			line: fmt.Sprintf("{:type :invoke, :f %s, :value %s, :process %d, :time %d}", fn, valExpr, op.Client, op.InvokeNs),
		})
		resType := ":ok"
		switch op.Outcome {
		case OpFail:
			resType = ":fail"
		case OpInfo:
			resType = ":info"
		}
		events = append(events, ednEvent{
			ts:   op.CompleteNs,
			line: fmt.Sprintf("{:type %s, :f %s, :value %s, :process %d, :time %d}", resType, fn, doneValExpr, op.Client, op.CompleteNs),
		})
	}
	sort.SliceStable(events, func(i, j int) bool {
		return events[i].ts < events[j].ts
	})
	var sb strings.Builder
	for _, ev := range events {
		sb.WriteString(ev.line)
		sb.WriteByte('\n')
	}
	return os.WriteFile(filepath.Join(outDir, filename), []byte(sb.String()), 0o644)
}
