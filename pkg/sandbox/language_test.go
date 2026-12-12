package sandbox

import (
	"strings"
	"testing"
)

func TestResolveStepsRunOnly(t *testing.T) {
	req := &RunRequest{
		FilesDir: "task-1",
		Steps:    []Step{{Command: []string{"python3", "-u", "main.py"}}},
	}
	steps, err := ResolveSteps(req)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 1 || !strings.Contains(steps[0].Command[0], "python") {
		t.Fatalf("unexpected steps: %+v", steps)
	}
	if steps[0].Name != "run" {
		t.Fatalf("default run name: %q", steps[0].Name)
	}
}

func TestResolveStepsRequireNonEmpty(t *testing.T) {
	if _, err := ResolveSteps(&RunRequest{}); err == nil {
		t.Fatal("empty steps should fail")
	}
	if _, err := ResolveSteps(&RunRequest{Steps: []Step{{}}}); err == nil {
		t.Fatal("empty command should fail")
	}
}

func TestSafeJoin(t *testing.T) {
	got, err := SafeJoin("/var/tmp/job", "a/b.txt")
	if err != nil || got != "/var/tmp/job/a/b.txt" {
		t.Fatalf("got=%q err=%v", got, err)
	}
	if _, err := SafeJoin("/var/tmp/job", "/etc/passwd"); err == nil {
		t.Fatal("expected absolute path error")
	}
	got2, err := SafeJoin("/var/tmp/job", "../../etc/passwd")
	if err != nil {
		t.Fatal(err)
	}
	if got2 != "/var/tmp/job/etc/passwd" {
		t.Fatalf("cleaned escape should stay under root, got %q", got2)
	}
}
