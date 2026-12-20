//go:build linux

package xray

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const parentDeathProbeEnv = "XUI_PARENT_DEATH_PROBE"

// The probe role runs before main: it starts one disposable child with the
// production spawner and then waits to be killed.
func init() {
	if os.Getenv(parentDeathProbeEnv) == "" {
		return
	}
	if os.Getenv(parentDeathProbeEnv) == "child" {
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	exe, err := os.Executable()
	if err != nil {
		os.Exit(3)
	}
	cmd := exec.CommandContext(context.Background(), exe)
	cmd.Env = append(os.Environ(), parentDeathProbeEnv+"=child")
	if err := spawnChild(cmd, make(chan struct{})); err != nil {
		fmt.Fprintln(os.Stderr, "probe-error:", err)
		os.Exit(3)
	}
	fmt.Println(cmd.Process.Pid)
	for {
		time.Sleep(time.Second)
	}
}

// spawnChild starts cmd on a dedicated OS thread that lives for the child's
// lifetime. The parent-death signal is armed before exec, so the kernel kills
// the child when this panel dies.
func spawnChild(cmd *exec.Cmd, release <-chan struct{}) error {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Pdeathsig = syscall.SIGKILL
	started := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		err := cmd.Start()
		started <- err
		if err != nil {
			runtime.UnlockOSThread()
			return
		}
		<-release
	}()
	return <-started
}

func attachChildLifetime(_ *exec.Cmd) {}

// ProbeParentDeath verifies on this host that killing the spawning panel
// removes its child within five seconds.
func ProbeParentDeath() error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	helper := exec.CommandContext(ctx, exe)
	helper.Env = append(os.Environ(), parentDeathProbeEnv+"=1")
	helper.Stderr = os.Stderr
	out, err := helper.StdoutPipe()
	if err != nil {
		return err
	}
	if err = helper.Start(); err != nil {
		return err
	}
	reader := bufio.NewReader(out)
	line, err := reader.ReadString('\n')
	if err != nil {
		_ = helper.Process.Kill()
		_ = helper.Wait()
		return fmt.Errorf("xray: parent-death probe produced no child: %w", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		_ = helper.Process.Kill()
		_ = helper.Wait()
		return fmt.Errorf("xray: parent-death probe reported %q: %w", line, err)
	}
	_ = helper.Process.Kill()
	_ = helper.Wait()
	deadline := time.Now().Add(5 * time.Second)
	for ctx.Err() == nil && time.Now().Before(deadline) {
		if syscall.Kill(pid, 0) != nil {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	return errors.New("xray: parent-death cleanup did not remove the child within 5s")
}
