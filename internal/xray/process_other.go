//go:build !windows && !linux

package xray

import (
	"errors"
	"os/exec"
)

// This platform has no parent-death mechanism, so V1 cannot advertise a
// bounded denial here.
func spawnChild(cmd *exec.Cmd, _ <-chan struct{}) error { return cmd.Start() }

func attachChildLifetime(_ *exec.Cmd) {}

func ProbeParentDeath() error {
	return errors.New("xray: parent-death cleanup is unsupported on this platform")
}
