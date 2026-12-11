package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"115togd/internal/store"
)

// Captured from rclone v1.75 `rclone move --use-json-log --log-level INFO`
// (pikpak -> drive) while a scraper moved each film directory out of the
// destination seconds after it landed; titles and Drive IDs are anonymised.
// All three files were moved; the directory-level errors only concern
// directory timestamps and must not void the file proof.
const logDownstreamTookAll = `{"time":"2026-12-11T16:24:48.867123589+08:00","level":"notice","msg":"Serving remote control on http://127.0.0.1:55720/","source":"rcserver/rcserver.go:151"}
{"time":"2026-12-11T16:33:47.641385614+08:00","level":"info","msg":"Copied (new)","size":4617490144,"object":"AAAA-448/site.example@AAAA-448.mp4","objectType":"*pikpak.Object","source":"operations/copy.go:380"}
{"time":"2026-12-11T16:33:50.266377366+08:00","level":"info","msg":"Deleted","object":"AAAA-448/site.example@AAAA-448.mp4","objectType":"*pikpak.Object","source":"operations/operations.go:581"}
{"time":"2026-12-11T16:34:03.421387914+08:00","level":"info","msg":"Copied (new)","size":4579745369,"object":"BBBB-198/site.example@BBBB-198.mp4","objectType":"*pikpak.Object","source":"operations/copy.go:380"}
{"time":"2026-12-11T16:34:04.46148023+08:00","level":"info","msg":"Deleted","object":"BBBB-198/site.example@BBBB-198.mp4","objectType":"*pikpak.Object","source":"operations/operations.go:581"}
{"time":"2026-12-11T16:36:16.959346138+08:00","level":"info","msg":"Copied (new)","size":6401958104,"object":"CCCC-047/site.example@CCCC-047.mp4","objectType":"*pikpak.Object","source":"operations/copy.go:380"}
{"time":"2026-12-11T16:36:19.652443125+08:00","level":"info","msg":"Deleted","object":"CCCC-047/site.example@CCCC-047.mp4","objectType":"*pikpak.Object","source":"operations/operations.go:581"}
{"time":"2026-12-11T16:36:19.904123663+08:00","level":"error","msg":"Failed to update directory timestamp or metadata: googleapi: Error 404: File not found: XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX., notFound","object":"AAAA-448","objectType":"string","source":"sync/sync.go:1222"}
{"time":"2026-12-11T16:36:19.910935518+08:00","level":"error","msg":"Failed to update directory timestamp or metadata: googleapi: Error 404: File not found: YYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYY., notFound","object":"BBBB-198","objectType":"string","source":"sync/sync.go:1222"}
{"time":"2026-12-11T16:36:20.535258005+08:00","level":"info","msg":"Set directory modification time (using DirSetModTime)","object":"CCCC-047","objectType":"string","source":"operations/operations.go:2753"}
{"time":"2026-12-11T16:36:20.535538448+08:00","level":"error","msg":"Attempt 1/3 failed with 3 errors and: failed to set directory modtime: 2 errors: last error: googleapi: Error 404: File not found: YYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYY., notFound","source":"cmd/cmd.go:283"}
{"time":"2026-12-11T16:36:21.404612706+08:00","level":"info","msg":"\nTransferred:   \t   14.528 GiB / 14.528 GiB, 100%, 10.017 MiB/s, ETA 0s\nDeleted:                3 (files), 0 (dirs), 14.528 GiB (freed)\nRenamed:                3\nTransferred:            3 / 3, 100%\nElapsed time:     11m30.8s\n\n","stats":{"bytes":15599193617,"checks":3,"deletedDirs":0,"deletes":3,"errors":0,"renames":3,"transfers":3},"source":"accounting/stats.go:551"}
{"time":"2026-12-11T16:36:21.404259261+08:00","level":"error","msg":"Attempt 2/3 succeeded","source":"cmd/cmd.go:263"}
`

// Same capture style: part A of a two-part film was moved, then the scraper
// took the film directory, so part B failed on every attempt and its source
// was kept. Only DDDD-081 and part A are proven.
const logPartialMove = `{"time":"2026-12-11T15:11:50.248593123+08:00","level":"info","msg":"Copied (new)","size":3667703362,"object":"DDDD-081/site.example@DDDD-081.mp4","objectType":"*pikpak.Object","source":"operations/copy.go:380"}
{"time":"2026-12-11T15:11:53.63260519+08:00","level":"info","msg":"Deleted","object":"DDDD-081/site.example@DDDD-081.mp4","objectType":"*pikpak.Object","source":"operations/operations.go:581"}
{"time":"2026-12-11T16:08:12.595147043+08:00","level":"info","msg":"Copied (new)","size":32414259767,"object":"EEEE-905/other.example@EEEE-905-A.mp4","objectType":"*pikpak.Object","source":"operations/copy.go:380"}
{"time":"2026-12-11T16:08:15.38019988+08:00","level":"info","msg":"Deleted","object":"EEEE-905/other.example@EEEE-905-A.mp4","objectType":"*pikpak.Object","source":"operations/operations.go:581"}
{"time":"2026-12-11T16:12:47.152438904+08:00","level":"error","msg":"Failed to copy: googleapi: Error 404: File not found: ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ., notFound","object":"EEEE-905/other.example@EEEE-905-B.mp4","objectType":"*pikpak.Object","source":"operations/copy.go:347"}
{"time":"2026-12-11T16:12:47.152720265+08:00","level":"error","msg":"Not deleting source as copy failed: googleapi: Error 404: File not found: ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ., notFound","object":"EEEE-905/other.example@EEEE-905-B.mp4","objectType":"*pikpak.Object","source":"operations/operations.go:516"}
{"time":"2026-12-11T16:12:47.374505996+08:00","level":"error","msg":"Failed to update directory timestamp or metadata: googleapi: Error 404: File not found: WWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWW., notFound","object":"DDDD-081","objectType":"string","source":"sync/sync.go:1222"}
{"time":"2026-12-11T16:12:47.431789013+08:00","level":"error","msg":"Attempt 1/3 failed with 4 errors and: failed to set directory modtime: 2 errors: last error: googleapi: Error 404: File not found: ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ., notFound","source":"cmd/cmd.go:283"}
{"time":"2026-12-11T16:12:50.547694611+08:00","level":"error","msg":"Failed to copy: googleapi: Error 404: File not found: ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ., notFound","object":"EEEE-905/other.example@EEEE-905-B.mp4","objectType":"*pikpak.Object","source":"operations/copy.go:347"}
{"time":"2026-12-11T16:12:50.547902879+08:00","level":"error","msg":"Not deleting source as copy failed: googleapi: Error 404: File not found: ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ., notFound","object":"EEEE-905/other.example@EEEE-905-B.mp4","objectType":"*pikpak.Object","source":"operations/operations.go:516"}
{"time":"2026-12-11T16:12:53.31377972+08:00","level":"notice","msg":"Failed to move with 3 errors: last error was: failed to set directory modtime: googleapi: Error 404: File not found: ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ., notFound","source":"cmd/cmd.go:336"}
`

func writeLog(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "job.log")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func manifestFile(p string, size int64) store.TransferJobFile {
	return store.TransferJobFile{Path: p, Size: size}
}

func TestMoveEvidenceFromRealLogs(t *testing.T) {
	ev, err := readMoveEvidence(writeLog(t, logDownstreamTookAll))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []store.TransferJobFile{
		manifestFile("AAAA-448/site.example@AAAA-448.mp4", 4617490144),
		manifestFile("BBBB-198/site.example@BBBB-198.mp4", 4579745369),
		manifestFile("CCCC-047/site.example@CCCC-047.mp4", 6401958104),
	} {
		if !ev.proven(f) {
			t.Fatalf("directory-level errors voided proof for %s", f.Path)
		}
	}
	if ev.proven(manifestFile("AAAA-448/site.example@AAAA-448.mp4", 1)) {
		t.Fatal("size mismatch accepted as proof")
	}

	ev, err = readMoveEvidence(writeLog(t, logPartialMove))
	if err != nil {
		t.Fatal(err)
	}
	if !ev.proven(manifestFile("DDDD-081/site.example@DDDD-081.mp4", 3667703362)) || !ev.proven(manifestFile("EEEE-905/other.example@EEEE-905-A.mp4", 32414259767)) {
		t.Fatal("moved files lack proof")
	}
	if ev.proven(manifestFile("EEEE-905/other.example@EEEE-905-B.mp4", 32465716163)) {
		t.Fatal("failed copy counted as moved")
	}
	if ev.proven(manifestFile("EEEE-905", 0)) {
		t.Fatal("directory entry counted as a file")
	}
}

func TestMoveEvidenceOrderingRules(t *testing.T) {
	line := func(level, msg, object string, size int64) string {
		entry := map[string]any{"time": "2026-12-11T16:00:00+08:00", "level": level, "msg": msg, "object": object, "objectType": "*pikpak.Object"}
		if size > 0 {
			entry["size"] = size
		}
		b, _ := json.Marshal(entry)
		return string(b) + "\n"
	}
	cases := []struct {
		name  string
		log   string
		want  bool
		file  string
		bytes int64
	}{
		{"copied without delete", line("info", "Copied (new)", "a.mkv", 5), false, "a.mkv", 5},
		{"delete without copy", line("info", "Deleted", "a.mkv", 0), false, "a.mkv", 5},
		{"retry attempt succeeds after error", line("error", "Failed to copy: 404", "a.mkv", 0) + line("error", "Not deleting source as copy failed: 404", "a.mkv", 0) + line("info", "Copied (new)", "a.mkv", 5) + line("info", "Deleted", "a.mkv", 0), true, "a.mkv", 5},
		{"error after copy voids proof", line("info", "Copied (new)", "a.mkv", 5) + line("error", "Failed to delete: permission denied", "a.mkv", 0) + line("info", "Deleted", "a.mkv", 0), false, "a.mkv", 5},
		{"error after delete voids proof", line("info", "Copied (new)", "a.mkv", 5) + line("info", "Deleted", "a.mkv", 0) + line("error", "something failed", "a.mkv", 0), false, "a.mkv", 5},
		{"replaced existing", line("info", "Copied (replaced existing)", "a.mkv", 5) + line("info", "Deleted", "a.mkv", 0), true, "a.mkv", 5},
		{"server-side move", line("info", "Moved (server-side)", "a.mkv", 0), true, "a.mkv", 5},
		{"other object only", line("info", "Copied (new)", "b.mkv", 5) + line("info", "Deleted", "b.mkv", 0), false, "a.mkv", 5},
		{"prefix of object", line("info", "Copied (new)", "dir/a.mkv.part", 5) + line("info", "Deleted", "dir/a.mkv.part", 0), false, "dir/a.mkv", 5},
		{"non-ascii name", line("info", "Copied (new)", "影片/第一部 中文.mkv", 5) + line("info", "Deleted", "影片/第一部 中文.mkv", 0), true, "影片/第一部 中文.mkv", 5},
		{"plain text log ignored", "2026/12/11 16:00:00 INFO  : a.mkv: Copied (new)\n2026/12/11 16:00:01 INFO  : a.mkv: Deleted\n", false, "a.mkv", 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, err := readMoveEvidence(writeLog(t, tc.log))
			if err != nil {
				t.Fatal(err)
			}
			if got := ev.proven(manifestFile(tc.file, tc.bytes)); got != tc.want {
				t.Fatalf("proven=%v want %v", got, tc.want)
			}
		})
	}
	if ev, err := readMoveEvidence(filepath.Join(t.TempDir(), "missing.log")); err != nil || len(ev) != 0 {
		t.Fatalf("missing log must mean no proof: %v %v", ev, err)
	}
}

func TestSettleMoveFilesNeedsMissingSourceAndProof(t *testing.T) {
	ev, _ := readMoveEvidence(writeLog(t, logPartialMove))
	files := []store.TransferJobFile{
		manifestFile("DDDD-081/site.example@DDDD-081.mp4", 3667703362),
		manifestFile("EEEE-905/other.example@EEEE-905-A.mp4", 32414259767),
		manifestFile("EEEE-905/other.example@EEEE-905-B.mp4", 32465716163),
		manifestFile("FFFF-001/f.mp4", 10),
		manifestFile("GGGG-002/g.mp4", 20),
	}
	present := map[string]bool{
		"EEEE-905/other.example@EEEE-905-A.mp4": true, // proof but source still present: not done
		"EEEE-905/other.example@EEEE-905-B.mp4": true,
	}
	entries := map[string]lsjsonEntry{"GGGG-002/g.mp4": {Path: "GGGG-002/g.mp4", Size: 20}}
	done, notes, unexplained := settleMoveFiles(files, present, entries, ev)
	if strings.Join(done, ",") != "DDDD-081/site.example@DDDD-081.mp4,GGGG-002/g.mp4" {
		t.Fatalf("done: %v", done)
	}
	if notes["DDDD-081/site.example@DDDD-081.mp4"] != NoteMovedDownstream || notes["GGGG-002/g.mp4"] != "" {
		t.Fatalf("notes: %v", notes)
	}
	if strings.Join(unexplained, ",") != "FFFF-001/f.mp4" {
		t.Fatalf("source vanished without proof must stay unexplained: %v", unexplained)
	}
}

func copyRequests(t *testing.T, f *executionFixture) [][]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.remote, "copy-requests.jsonl"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatal(err)
	}
	var out [][]string
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	for sc.Scan() {
		var paths []string
		if err := json.Unmarshal(sc.Bytes(), &paths); err != nil {
			t.Fatal(err)
		}
		out = append(out, paths)
	}
	return out
}

func taskFiles(t *testing.T, f *executionFixture, jobID string) map[string]store.TransferJobFile {
	t.Helper()
	files, err := f.st.AllTaskFiles(context.Background(), jobID)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]store.TransferJobFile{}
	for _, file := range files {
		out[file.Path] = file
	}
	return out
}

func TestMoveCompletesWhenDownstreamTakesFiles(t *testing.T) {
	f := newExecutionFixture(t, false)
	f.rule.BatchSize = 10
	_ = f.st.UpsertRule(context.Background(), f.rule)
	f.write(t, "A/a.mkv", "part-a")
	f.write(t, "B/b.mkv", "part-bb")
	f.write(t, "C/影片 c.mkv", "part-ccc")
	_ = os.WriteFile(filepath.Join(f.remote, "steal-dest"), []byte("1"), 0o600)
	job := f.queue(t)
	if n := len(taskFiles(t, f, job.JobID)); n != 3 {
		t.Fatalf("manifest: %d", n)
	}
	result := f.run(t, job)
	if result.Status != store.TransferStatusDone {
		t.Fatalf("downstream move reported as failure: %+v", result)
	}
	for p, file := range taskFiles(t, f, job.JobID) {
		if file.State != "done" || file.Note != NoteMovedDownstream {
			t.Fatalf("%s: state=%s note=%q", p, file.State, file.Note)
		}
	}
	assertTransferResultContract(t, f.st, result, "", "mock:/library")
}

func TestMoveRetryOnlyCopiesUnprovenFiles(t *testing.T) {
	f := newExecutionFixture(t, false)
	f.rule.BatchSize = 10
	_ = f.st.UpsertRule(context.Background(), f.rule)
	f.write(t, "A/a.mkv", "part-a")
	f.write(t, "B/b.mkv", "part-bb")
	f.write(t, "C/c.mkv", "part-ccc")
	_ = os.WriteFile(filepath.Join(f.remote, "steal-dest"), []byte("1"), 0o600)
	_ = os.WriteFile(filepath.Join(f.remote, "fail-copy-once"), []byte("1"), 0o600)
	failed := f.run(t, f.queue(t))
	if failed.Status != store.TransferStatusFailed {
		t.Fatalf("injected failure ignored: %+v", failed)
	}
	files := taskFiles(t, f, failed.JobID)
	if files["A/a.mkv"].State != "done" || files["A/a.mkv"].Note != NoteMovedDownstream || files["B/b.mkv"].State != "failed" {
		t.Fatalf("partial move settled wrongly: %+v", files)
	}
	// Tasks settled by earlier releases marked proven files failed too; the
	// retry must still recognise them from the predecessor's log.
	if _, err := f.st.DB().Exec(`UPDATE transfer_job_files SET state='failed',note='' WHERE job_id=?`, failed.JobID); err != nil {
		t.Fatal(err)
	}
	failed, _, _ = f.st.GetTransferJob(context.Background(), failed.JobID)
	retry, err := RetryTask(context.Background(), f.st, failed, newID(), "")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(taskFiles(t, f, retry.JobID)); n != 3 {
		t.Fatalf("retry manifest: %d", n)
	}
	result := f.run(t, retry)
	if result.Status != store.TransferStatusDone {
		t.Fatalf("retry failed: %+v", result)
	}
	requests := copyRequests(t, f)
	if last := requests[len(requests)-1]; strings.Join(last, ",") != "B/b.mkv,C/c.mkv" {
		t.Fatalf("retry recopied proven file: %v", last)
	}
	files = taskFiles(t, f, retry.JobID)
	for _, p := range []string{"A/a.mkv", "B/b.mkv", "C/c.mkv"} {
		if files[p].State != "done" || files[p].Note != NoteMovedDownstream {
			t.Fatalf("%s: %+v", p, files[p])
		}
	}
}

func TestMoveRetryWithEverythingProvenSkipsRclone(t *testing.T) {
	f := newExecutionFixture(t, false)
	f.write(t, "A/a.mkv", "part-a")
	job := f.queue(t)
	// The file was moved by an earlier attempt whose result was lost.
	logged := `{"level":"info","msg":"Copied (new)","size":6,"object":"A/a.mkv","objectType":"*local.Object"}` + "\n" +
		`{"level":"info","msg":"Deleted","object":"A/a.mkv","objectType":"*local.Object"}` + "\n"
	_ = os.MkdirAll(filepath.Dir(job.LogPath), 0o755)
	if err := os.WriteFile(job.LogPath, []byte(logged), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(filepath.Join(f.source, "A", "a.mkv"))
	result := f.run(t, job)
	if result.Status != store.TransferStatusDone {
		t.Fatalf("resumed task ignored proof: %+v", result)
	}
	if requests := copyRequests(t, f); len(requests) != 0 {
		t.Fatalf("rclone ran for nothing: %v", requests)
	}
}

func TestMoveSourceVanishedWithoutProofStillFails(t *testing.T) {
	f := newExecutionFixture(t, false)
	f.rule.BatchSize = 10
	_ = f.st.UpsertRule(context.Background(), f.rule)
	f.write(t, "A/a.mkv", "part-a")
	f.write(t, "B/b.mkv", "part-bb")
	job := f.queue(t)
	_ = os.Remove(filepath.Join(f.source, "A", "a.mkv"))
	result := f.run(t, job)
	if result.Status != store.TransferStatusFailed || !strings.Contains(result.Error, "源文件在任务执行期间消失") {
		t.Fatalf("vanished source accepted: %+v", result)
	}
	if _, err := os.Stat(filepath.Join(f.source, "B", "b.mkv")); err != nil {
		t.Fatal("failed task moved remaining files")
	}
	retry, err := RetryTask(context.Background(), f.st, result, newID(), "")
	if err != nil {
		t.Fatal(err)
	}
	if again := f.run(t, retry); again.Status != store.TransferStatusFailed {
		t.Fatalf("retry swallowed vanished source: %+v", again)
	}
}
