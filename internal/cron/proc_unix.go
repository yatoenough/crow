//go:build unix

package cron

import (
	"os/exec"
	"syscall"
)

// setProcessGroup runs the command in its own process group and, on cancel,
// kills the whole group so children of the shell don't outlive a timeout.
func setProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}
