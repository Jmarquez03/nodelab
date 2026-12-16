package setup

import (
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestSettingsRoundTrip(t *testing.T) {
	s := &Setup{Dir: t.TempDir()}
	if st := s.Load(); st.Done || st.Runtime != "" {
		t.Fatalf("fresh settings = %+v", st)
	}
	if err := s.Save(Settings{Runtime: "vm"}); err == nil {
		t.Fatal("saved an unknown runtime")
	}
	if err := s.Save(Settings{Runtime: "process", Done: true}); err != nil {
		t.Fatal(err)
	}
	if st := s.Load(); !st.Done || st.Runtime != "process" {
		t.Fatalf("loaded %+v", st)
	}
}

func TestJobs(t *testing.T) {
	s := &Setup{Dir: t.TempDir(), Image: "img", Exe: `C:\it's here\nodelab.exe`}
	if _, err := s.Command("rm -rf"); err == nil {
		t.Fatal("ran an unknown job")
	}
	fw, _ := s.Command("firewall")
	if arg := strings.Join(fw.Args, " "); !strings.Contains(arg, `program="C:\it''s here\nodelab.exe"`) || !strings.Contains(arg, "RunAs") {
		t.Fatalf("firewall command doesn't quote the path or elevate: %s", arg)
	}

	if err := s.run("echo", exec.Command(os.Getenv("ComSpec"), "/c", "echo hello && ping -n 2 127.0.0.1 >nul")); err != nil {
		t.Fatal(err)
	}
	if err := s.run("again", exec.Command(os.Getenv("ComSpec"), "/c", "echo")); err == nil {
		t.Fatal("started a second job while one runs")
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.Check().Job.Running && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if j := s.Check().Job; j.Running || j.Error != "" || !strings.Contains(j.Output, "hello") {
		t.Fatalf("job = %+v", j)
	}
	s.run("fail", exec.Command(os.Getenv("ComSpec"), "/c", "exit 3"))
	for s.Check().Job.Running {
		time.Sleep(50 * time.Millisecond)
	}
	if j := s.Check().Job; j.Error == "" {
		t.Fatalf("failed job reported no error: %+v", j)
	}
}
