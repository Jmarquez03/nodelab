package templates

import (
	"testing"

	"github.com/Jmarquez03/nodelab/internal/sim"
)

// Every shipped template parses and loads into a Docker lab.
func TestTemplatesLoad(t *testing.T) {
	list := List()
	if len(list) < 3 {
		t.Fatalf("templates: %+v", list)
	}
	for _, info := range list {
		tp, err := Get(info.Name)
		if err != nil || info.Description == "" {
			t.Fatalf("%s: %v (description %q)", info.Name, err, info.Description)
		}
		if err := sim.New(nil, "img", "http://127.0.0.1:1", "docker").Load(tp); err != nil {
			t.Fatalf("%s: %v", info.Name, err)
		}
	}
	for _, info := range list {
		if want := info.Name == "databases" || info.Name == "load-test"; info.NeedsDocker != want {
			t.Fatalf("%s: needsDocker = %v", info.Name, info.NeedsDocker)
		}
	}
	if _, err := Get("../go.mod"); err == nil {
		t.Fatal("template name escaped the templates folder")
	}
}
