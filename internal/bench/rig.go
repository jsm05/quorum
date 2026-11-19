package bench

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Rig describes the machine a result came from (EVAL 5.1).
type Rig struct {
	CPU        string  `json:"cpu"`
	Cores      int     `json:"cores"`
	GOMAXPROCS int     `json:"gomaxprocs"`
	RAMGB      float64 `json:"ram_gb"`
	Disk       string  `json:"disk"`
	OS         string  `json:"os"`
	Go         string  `json:"go"`
	Commit     string  `json:"commit"`
	Fsync      Summary `json:"fsync_probe"`
	FsyncNote  string  `json:"fsync_note,omitempty"`
	Taken      string  `json:"taken"`
}

// FsyncProbe appends 4 KiB and fsyncs, n times, in dir, and summarises the
// fsync latencies. Every Quorum write waits for at least one fsync, so this
// is the floor under every latency number.
func FsyncProbe(dir string, n int) (Summary, error) {
	f, err := os.CreateTemp(dir, "fsync-probe-*")
	if err != nil {
		return Summary{}, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	buf := make([]byte, 4096)
	var h Hist
	for i := 0; i < n; i++ {
		if _, err := f.Write(buf); err != nil {
			return Summary{}, err
		}
		start := time.Now()
		if err := f.Sync(); err != nil {
			return Summary{}, err
		}
		h.Record(time.Since(start))
	}
	return h.Summary(), nil
}

func firstLine(path, prefix string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), prefix) {
			_, v, _ := strings.Cut(sc.Text(), ":")
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func run(name string, args ...string) string {
	b, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// CaptureRig records the machine, and runs the fsync probe in dir.
func CaptureRig(dir string) (Rig, error) {
	r := Rig{Cores: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), Go: runtime.Version(),
		Taken: time.Now().Format(time.RFC3339)}
	r.CPU = firstLine("/proc/cpuinfo", "model name")
	var kb float64
	fmt.Sscanf(firstLine("/proc/meminfo", "MemTotal"), "%f", &kb)
	r.RAMGB = float64(int(kb/1024/1024*10)) / 10
	abs, _ := filepath.Abs(dir)
	r.Disk = run("df", "-hT", abs)
	if i := strings.Index(r.Disk, "\n"); i >= 0 {
		r.Disk = strings.Join(strings.Fields(r.Disk[i+1:]), " ")
	}
	r.OS = run("uname", "-srm")
	r.Commit = run("git", "rev-parse", "--short", "HEAD")
	var err error
	if r.Fsync, err = FsyncProbe(dir, 1000); err != nil {
		return r, err
	}
	if r.Fsync.P50 < 0.05 {
		r.FsyncNote = "fsync p50 under 50 us: the disk or VM is probably not really syncing; label results from this rig"
	}
	return r, nil
}
