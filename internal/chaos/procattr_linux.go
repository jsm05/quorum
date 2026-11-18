//go:build linux

package chaos

import (
	"os/exec"
	"syscall"
)

// orphanProof makes the kernel kill a node process if the harness dies,
// so an interrupted campaign leaves no quorumd running.
func orphanProof(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
