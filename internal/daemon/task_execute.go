package daemon

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"115togd/internal/store"
)

func rcloneAvailable() (bool, string) { p, err := exec.LookPath("rclone"); return err == nil, p }

func (s *Supervisor) executeTask(ctx context.Context, job store.TransferJob, spec TransferSpec, settings store.RuntimeSettings, port int, handle *JobHandle) {
	started := time.Now()
	bytes := job.BytesDone
	var donePaths []string
	notes := map[string]string{}
	err := s.performTask(ctx, &job, spec, settings, port, &bytes, &donePaths, notes)
	status := store.TransferStatusDone
	message := ""
	if err != nil {
		status = store.TransferStatusFailed
		message = redactMessage(err.Error())
	}
	if handle.Terminated() || errors.Is(err, context.Canceled) || errors.Is(err, errTerminatedByUser) {
		status = store.TransferStatusTerminated
		message = "任务已终止，可从文件清单重试"
	}
	final, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rule := *spec.RuleSnapshot
	result := map[string]any{
		"operation": spec.Operation,
		"rule_id":   rule.ID,
		"phase":     job.Phase,
		"progress":  handle.Progress(bytes, status == store.TransferStatusDone),
		"destination": map[string]any{
			"remote":  rule.DstRemote,
			"root":    rule.DstPath,
			"subpath": spec.DestinationSubpath,
			"path":    destinationSpec(effectiveRule(rule, spec)),
		},
		"totals": map[string]any{
			"files_total":  len(spec.Files),
			"files_done":   len(donePaths),
			"files_failed": len(spec.Files) - len(donePaths),
			"bytes_done":   bytes,
		},
	}
	speed := float64(max(int64(0), bytes-job.BytesDone)) / max(1.0, time.Since(started).Seconds())
	if e := s.st.CompleteTaskNoted(final, job.JobID, status, bytes, speed, message, donePaths, notes, result); e != nil {
		log.Printf("task %s: save result: %v", job.JobID, e)
	}
	if job.CallbackURL != "" {
		s.dispatchTransferCallback(final, job.JobID)
	}
}

func (s *Supervisor) performTask(ctx context.Context, job *store.TransferJob, spec TransferSpec, settings store.RuntimeSettings, port int, bytes *int64, donePaths *[]string, notes map[string]string) error {
	rule := effectiveRule(*spec.RuleSnapshot, spec)
	jobDir := filepath.Join(filepath.Dir(settings.LogDir), "jobs", job.RuleID, job.JobID)
	if err := os.MkdirAll(jobDir, 0o755); err != nil {
		return err
	}
	if !rule.AtomicPublish {
		if spec.Operation == "move" {
			return s.performMoveTask(ctx, job, spec, rule, settings, port, jobDir, bytes, donePaths, notes)
		}
		if _, err := sourceUnchanged(ctx, rule, settings, spec.Files, false); err != nil {
			return err
		}
		list, err := writeTaskFileList(jobDir, spec.Files)
		if err != nil {
			return err
		}
		worker := &ruleWorker{st: s.st, rule: rule, jr: s.jobs}
		job.Phase = "copying"
		if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, ""); err != nil {
			return err
		}
		res := worker.runWithMetrics(ctx, settings, port, list, job.LogPath, job.JobID)
		*bytes += res.BytesDone
		if res.Err == nil {
			job.Phase = "verifying"
			if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, ""); err != nil {
				return err
			}
		}
		entries, verifyErr := listDestination(ctx, rule, settings)
		if verifyErr == nil {
			*donePaths = verifiedPaths(spec.Files, entries)
		}
		if _, sourceErr := sourceUnchanged(ctx, rule, settings, spec.Files, false); sourceErr != nil {
			*donePaths = nil
			return sourceErr
		}
		if res.Err != nil {
			return res.Err
		}
		if verifyErr != nil {
			return verifyErr
		}
		if len(*donePaths) != len(spec.Files) {
			return fmt.Errorf("任务尚未完成：已验证 %d/%d 个文件", len(*donePaths), len(spec.Files))
		}
		job.Phase = "completed"
		return s.st.SetTaskPhase(ctx, job.JobID, job.Phase, "")
	}
	if err := ensureDestinationParent(ctx, rule, settings); err != nil {
		return err
	}
	exists, err := destinationExists(ctx, rule, settings)
	if err != nil {
		return err
	}
	if exists {
		if job.Phase != "publishing" && job.Phase != "cleanup" {
			return errors.New("正式影片目录已存在，不能将其他任务的文件作为本次发布结果；源文件和暂存内容已保留")
		}
		if job.Phase == "publishing" {
			if job.StagePath == "" {
				return errors.New("缺少原暂存目录，无法确认发布是否完成")
			}
			stageRule := rule
			stageRule.DstPath = job.StagePath
			stageExists, err := destinationExists(ctx, stageRule, settings)
			if err != nil {
				return err
			}
			if stageExists {
				return errors.New("正式目录和原暂存目录同时存在，发布存在冲突；源文件和暂存内容已保留")
			}
		}
		entries, err := listDestination(ctx, rule, settings)
		if err != nil {
			return err
		}
		if !manifestMatches(spec.Files, entries) {
			return errors.New("正式影片目录已存在但与完整清单不符；暂存内容已保留，请先处理目标目录冲突")
		}
		job.Phase = "cleanup"
	} else {
		if job.Phase == "cleanup" {
			return errors.New("已发布的目标目录丢失，保留源文件并停止清理")
		}
		if _, err := sourceUnchanged(ctx, rule, settings, spec.Files, false); err != nil {
			return err
		}
		if err := assertCompleteSource(ctx, rule, settings, spec.Files); err != nil {
			return err
		}
		if job.StagePath == "" {
			job.StagePath = joinRemotePath(rule.StagingPath, job.JobID)
		}
		if err := validateStage(rule, job.StagePath); err != nil {
			return err
		}
		stageRule := rule
		stageRule.DstPath = job.StagePath
		stageRule.TransferMode = "copy"
		job.Phase = "copying"
		if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, job.StagePath); err != nil {
			return err
		}
		remaining, err := stagedFilesToTransfer(ctx, rule, settings, job.StagePath, spec.Files)
		if err != nil {
			return err
		}
		if len(remaining) > 0 {
			list, err := writeTaskFileList(jobDir, remaining)
			if err != nil {
				return err
			}
			worker := &ruleWorker{st: s.st, rule: stageRule, jr: s.jobs}
			res := worker.runWithMetrics(ctx, settings, port, list, job.LogPath, job.JobID)
			*bytes += res.BytesDone
			if res.Err != nil {
				return res.Err
			}
		}
		job.Phase = "verifying"
		if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, job.StagePath); err != nil {
			return err
		}
		staged, err := listDestination(ctx, stageRule, settings)
		if err != nil {
			return err
		}
		if !manifestMatches(spec.Files, staged) || len(staged) != len(spec.Files) {
			return errors.New("暂存目录未通过整组文件数量/大小校验")
		}
		if err := assertCompleteSource(ctx, rule, settings, spec.Files); err != nil {
			return err
		}
		job.Phase = "publishing"
		if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, job.StagePath); err != nil {
			return err
		}
		// Recheck immediately before the directory metadata operation.
		if occupied, err := destinationExists(ctx, rule, settings); err != nil {
			return err
		} else if occupied {
			return errors.New("发布前正式目录已被占用，暂存内容已保留")
		}
		if err := publishDirectory(ctx, rule, settings, job.StagePath); err != nil {
			return err
		}
		published, err := listDestination(ctx, rule, settings)
		if err != nil {
			return err
		}
		if !manifestMatches(spec.Files, published) {
			return errors.New("发布后的影片目录校验失败，保留源文件")
		}
		job.Phase = "cleanup"
	}
	if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, job.StagePath); err != nil {
		return err
	}
	if spec.Operation == "move" {
		present, err := sourceUnchanged(ctx, rule, settings, spec.Files, true)
		if err != nil {
			return err
		}
		if len(present) > 0 {
			cleanup := filepath.Join(jobDir, "cleanup.txt")
			if err := os.WriteFile(cleanup, []byte(strings.Join(present, "\n")+"\n"), 0o600); err != nil {
				return err
			}
			if _, err := metadataCommand(ctx, settings, "delete", sourceSpec(rule), "--files-from-raw", cleanup); err != nil {
				return err
			}
		}
		remaining, err := sourceUnchanged(ctx, rule, settings, spec.Files, true)
		if err != nil {
			return err
		}
		if len(remaining) > 0 {
			return errors.New("影片已发布，源文件清理未完成，可重试清理阶段")
		}
	}
	for _, f := range spec.Files {
		*donePaths = append(*donePaths, f.Path)
	}
	job.Phase = "completed"
	return s.st.SetTaskPhase(ctx, job.JobID, job.Phase, job.StagePath)
}

// performMoveTask runs a non-atomic move. Downstream tools may take a file out
// of the destination seconds after it lands, so a file whose source is gone is
// accepted when either the destination still holds it with the same size or
// the task's rclone logs prove rclone copied it and deleted the source. A
// source that vanished without such proof still fails the task.
func (s *Supervisor) performMoveTask(ctx context.Context, job *store.TransferJob, spec TransferSpec, rule store.Rule, settings store.RuntimeSettings, port int, jobDir string, bytes *int64, donePaths *[]string, notes map[string]string) error {
	presentList, err := sourceUnchanged(ctx, rule, settings, spec.Files, true)
	if err != nil {
		return err
	}
	present := pathSet(presentList)
	var remaining []store.TransferJobFile
	for _, f := range spec.Files {
		if present[f.Path] {
			remaining = append(remaining, f)
		}
	}
	if len(remaining) < len(spec.Files) {
		// A restarted or retried task: an earlier attempt may already have
		// moved some files. Only proven moves are skipped.
		ev, err := s.taskMoveEvidence(ctx, *job)
		if err != nil {
			return err
		}
		var entries map[string]lsjsonEntry
		for _, f := range spec.Files {
			if !present[f.Path] && !ev.proven(f) {
				// An unreadable (e.g. not yet created) destination simply
				// offers no proof; the file then stays unexplained.
				entries, _ = listDestination(ctx, rule, settings)
				break
			}
		}
		if _, _, unexplained := settleMoveFiles(spec.Files, present, entries, ev); len(unexplained) > 0 {
			return fmt.Errorf("源文件在任务执行期间消失：%s", unexplained[0])
		}
	}
	var res jobResult
	if len(remaining) > 0 {
		list, err := writeTaskFileList(jobDir, remaining)
		if err != nil {
			return err
		}
		worker := &ruleWorker{st: s.st, rule: rule, jr: s.jobs}
		job.Phase = "copying"
		if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, ""); err != nil {
			return err
		}
		res = worker.runWithMetrics(ctx, settings, port, list, job.LogPath, job.JobID)
		*bytes += res.BytesDone
	}
	if res.Err == nil {
		job.Phase = "verifying"
		if err := s.st.SetTaskPhase(ctx, job.JobID, job.Phase, ""); err != nil {
			return err
		}
	}
	entries, verifyErr := listDestination(ctx, rule, settings)
	if verifyErr != nil {
		entries = nil
	}
	presentList, err = sourceUnchanged(ctx, rule, settings, spec.Files, true)
	if err != nil {
		return err
	}
	ev, err := s.taskMoveEvidence(ctx, *job)
	if err != nil {
		return err
	}
	done, moved, _ := settleMoveFiles(spec.Files, pathSet(presentList), entries, ev)
	*donePaths = done
	for p, note := range moved {
		notes[p] = note
	}
	complete := len(done) == len(spec.Files)
	if res.Err != nil {
		// rclone also exits non-zero when it cannot set the modification time
		// of a directory the downstream tool already moved away. Once every
		// file is accounted for the move itself succeeded; cancellation never
		// counts as success.
		if !complete || ctx.Err() != nil || errors.Is(res.Err, errTerminatedByUser) || errors.Is(res.Err, errTerminatedBySignal) {
			return res.Err
		}
		log.Printf("task %s: rclone reported %v, but every file is verified or proven moved", job.JobID, redactMessage(res.Err.Error()))
	}
	if !complete {
		if verifyErr != nil {
			return verifyErr
		}
		return fmt.Errorf("任务尚未完成：已验证 %d/%d 个文件", len(done), len(spec.Files))
	}
	job.Phase = "completed"
	return s.st.SetTaskPhase(ctx, job.JobID, job.Phase, "")
}

func pathSet(paths []string) map[string]bool {
	set := make(map[string]bool, len(paths))
	for _, p := range paths {
		set[p] = true
	}
	return set
}

func writeTaskFileList(dir string, files []store.TransferJobFile) (string, error) {
	var b strings.Builder
	for _, f := range files {
		if !validRelativeFile(f.Path) {
			return "", errors.New("文件清单包含非法路径")
		}
		b.WriteString(f.Path)
		b.WriteByte('\n')
	}
	p := filepath.Join(dir, "files.txt")
	return p, os.WriteFile(p, []byte(b.String()), 0o600)
}
func assertCompleteSource(ctx context.Context, rule store.Rule, settings store.RuntimeSettings, files []store.TransferJobFile) error {
	if _, err := sourceUnchanged(ctx, rule, settings, files, false); err != nil {
		return err
	}
	entries, err := scanRule(ctx, rule, settings)
	if err != nil {
		return err
	}
	entries, err = store.TransferEntries(rule, entries)
	if err != nil {
		return err
	}
	if len(entries) != len(files) {
		return errors.New("影片目录在传输期间新增或移除了文件，未发布，请重新核对完整清单")
	}
	return nil
}
