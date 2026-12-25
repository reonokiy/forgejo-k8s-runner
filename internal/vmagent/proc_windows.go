//go:build windows

package vmagent

import (
	"os/exec"
	"strconv"
)

func configureProc(_ *exec.Cmd, _ string) error {
	return nil
}

func killProcessTree(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	// Terminate the entire process tree (/T) forcefully (/F).
	if err := exec.Command("taskkill.exe", "/T", "/F", "/PID", strconv.Itoa(cmd.Process.Pid)).Run(); err != nil {
		_ = cmd.Process.Kill()
	}
}
