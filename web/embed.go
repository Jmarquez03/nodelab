// Package web embeds the built UI. Run `npm run build` in this folder before `go build`.
package web

import "embed"

//go:embed dist
var Dist embed.FS
