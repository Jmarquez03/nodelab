// Package templates holds the starter topologies shipped inside nodelab.exe.
package templates

import (
	"embed"
	"fmt"
	"io/fs"
	"strings"

	"github.com/Jmarquez03/nodelab/internal/sim"
)

//go:embed *.nodelab.yaml
var files embed.FS

const ext = ".nodelab.yaml"

type Info struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

func List() []Info {
	names, _ := fs.Glob(files, "*"+ext)
	var out []Info
	for _, f := range names {
		name := strings.TrimSuffix(f, ext)
		t, _ := Get(name) // shipped templates are parsed in tests
		out = append(out, Info{Name: name, Description: t.Description})
	}
	return out
}

func Get(name string) (sim.Topology, error) {
	b, err := files.ReadFile(name + ext)
	if err != nil {
		return sim.Topology{}, fmt.Errorf("no template %q", name)
	}
	return sim.ParseTopology(b)
}
