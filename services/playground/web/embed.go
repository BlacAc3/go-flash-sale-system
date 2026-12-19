// Package web holds the playground's browser UI, compiled into the binary.
package web

import "embed"

//go:embed static
var FS embed.FS
