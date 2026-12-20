package xray

import (
	"os/exec"
	"runtime"
	"syscall"
	"testing"
	"time"
)

// A stall is not parent death: the probe must observe the kernel removing the
// child, not merely a process that is still running after the spawner exits.
func TestParentDeathRemovesChild(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("parent-death cleanup is unsupported on %s", runtime.GOOS)
	}
	t.Setenv("PATH", t.TempDir())
	if err := ProbeParentDeath(); err != nil {
		t.Fatal(err)
	}
}

func TestSpawnChildKeepsRunningChildAlive(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("parent-death spawner is unsupported on %s", runtime.GOOS)
	}
	cmd := exec.Command("sleep", "5")
	release := make(chan struct{})
	if err := spawnChild(cmd, release); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		close(release)
	}()
	time.Sleep(200 * time.Millisecond)
	if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("child died while its spawner thread was still alive: %v", err)
	}
}
