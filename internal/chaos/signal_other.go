//go:build !unix

package chaos

import (
	"errors"
	"os"
)

const canPause = false

var errNoPause = errors.New("chaos: pausing processes needs a Unix system")

func pauseProcess(*os.Process) error  { return errNoPause }
func resumeProcess(*os.Process) error { return errNoPause }
func termProcess(p *os.Process) error { return p.Kill() }
