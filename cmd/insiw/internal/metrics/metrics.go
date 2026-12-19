package metrics

import (
	"fmt"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

type Sample struct {
	RSSBytes   uint64  `json:"rssBytes"`
	CPUPercent float64 `json:"cpuPercent"`
}

func SamplePID(pid int) (Sample, error) {
	if pid <= 0 {
		return Sample{}, fmt.Errorf("invalid pid")
	}
	if runtime.GOOS == "windows" {
		return Sample{}, fmt.Errorf("process sampling is not implemented on windows")
	}

	out, err := exec.Command("ps", "-o", "rss=", "-o", "pcpu=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return Sample{}, err
	}
	fields := strings.Fields(string(out))
	if len(fields) < 2 {
		return Sample{}, fmt.Errorf("unexpected ps output %q", strings.TrimSpace(string(out)))
	}
	rssKB, err := strconv.ParseUint(fields[0], 10, 64)
	if err != nil {
		return Sample{}, fmt.Errorf("parse rss: %w", err)
	}
	cpu, err := strconv.ParseFloat(fields[1], 64)
	if err != nil {
		return Sample{}, fmt.Errorf("parse cpu: %w", err)
	}
	return Sample{RSSBytes: rssKB * 1024, CPUPercent: cpu}, nil
}
