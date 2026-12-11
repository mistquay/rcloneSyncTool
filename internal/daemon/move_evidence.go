package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"

	"115togd/internal/store"
)

// NoteMovedDownstream marks a manifest file whose move was proven by the rclone
// log but which a downstream tool (e.g. a scraper) already took out of the
// destination before verification.
const NoteMovedDownstream = "已被下游移走"

type moveObjectState struct {
	copied bool
	done   bool
	size   int64 // size reported by the Copied line; -1 when unknown
}

// moveEvidence replays rclone --use-json-log output in order and records, per
// object, whether rclone proved it copied the file and then deleted the source.
// Only an exact object match counts: directory-level errors (objectType
// "string") never touch a file entry. A later error for the same object voids
// earlier proof, while a retry attempt that succeeds after an error re-earns it.
type moveEvidence map[string]*moveObjectState

func (ev moveEvidence) readLog(logPath string) error {
	if strings.TrimSpace(logPath) == "" {
		return nil
	}
	f, err := os.Open(logPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		ev.apply(sc.Bytes())
	}
	return sc.Err()
}

func (ev moveEvidence) apply(line []byte) {
	trimmed := strings.TrimSpace(string(line))
	if !strings.HasPrefix(trimmed, "{") {
		return
	}
	var entry struct {
		Level  string `json:"level"`
		Msg    string `json:"msg"`
		Object string `json:"object"`
		Size   *int64 `json:"size"`
	}
	if json.Unmarshal([]byte(trimmed), &entry) != nil || entry.Object == "" {
		return
	}
	level := strings.ToLower(entry.Level)
	st := ev[entry.Object]
	if st == nil {
		st = &moveObjectState{size: -1}
		ev[entry.Object] = st
	}
	switch {
	case level == "error" || level == "critical" || level == "fatal":
		st.copied, st.done = false, false
	case level != "info" && level != "notice":
		return
	case strings.HasPrefix(entry.Msg, "Copied"):
		st.copied, st.done, st.size = true, false, -1
		if entry.Size != nil {
			st.size = *entry.Size
		}
	case strings.HasPrefix(entry.Msg, "Moved"):
		// Server-side moves report a single "Moved (server-side)" line; the
		// source is gone once it is logged and no separate "Deleted" follows.
		st.copied, st.done, st.size = false, true, -1
		if entry.Size != nil {
			st.size = *entry.Size
		}
	case entry.Msg == "Deleted":
		if st.copied {
			st.done = true
		}
	}
}

// proven reports whether the log proves rclone moved this manifest file.
func (ev moveEvidence) proven(f store.TransferJobFile) bool {
	st := ev[f.Path]
	return st != nil && st.done && (st.size < 0 || st.size == f.Size)
}

func readMoveEvidence(logPaths ...string) (moveEvidence, error) {
	ev := moveEvidence{}
	for _, p := range logPaths {
		if err := ev.readLog(p); err != nil {
			return nil, err
		}
	}
	return ev, nil
}

// taskLogChain returns the rclone logs of a task and the tasks it retries,
// oldest first. A retry runs under a new id and log, so proof that an earlier
// attempt already moved a file lives in its predecessors' logs.
func (s *Supervisor) taskLogChain(ctx context.Context, job store.TransferJob) []string {
	logs := []string{job.LogPath}
	seen := map[string]bool{job.JobID: true}
	for prev := job.RetryOf; prev != "" && !seen[prev] && len(logs) < 64; {
		seen[prev] = true
		previous, ok, err := s.st.GetTransferJob(ctx, prev)
		if err != nil || !ok {
			break
		}
		logs = append(logs, previous.LogPath)
		prev = previous.RetryOf
	}
	for i, j := 0, len(logs)-1; i < j; i, j = i+1, j-1 {
		logs[i], logs[j] = logs[j], logs[i]
	}
	return logs
}

func (s *Supervisor) taskMoveEvidence(ctx context.Context, job store.TransferJob) (moveEvidence, error) {
	return readMoveEvidence(s.taskLogChain(ctx, job)...)
}

// settleMoveFiles applies the move completion rule to every manifest file.
// A file is done only when its source is gone and either the destination holds
// it with the same size or the rclone log proves it was copied and its source
// deleted. Source disappearance alone never counts.
func settleMoveFiles(files []store.TransferJobFile, present map[string]bool, entries map[string]lsjsonEntry, ev moveEvidence) (done []string, notes map[string]string, unexplained []string) {
	notes = map[string]string{}
	for _, f := range files {
		if present[f.Path] {
			continue
		}
		if e, ok := entries[f.Path]; ok && e.Size == f.Size {
			done = append(done, f.Path)
			continue
		}
		if ev.proven(f) {
			done = append(done, f.Path)
			notes[f.Path] = NoteMovedDownstream
			continue
		}
		unexplained = append(unexplained, f.Path)
	}
	return done, notes, unexplained
}
