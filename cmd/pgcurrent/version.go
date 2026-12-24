package main

import "runtime/debug"

// version is the release's version, set when it is built:
//
//	go build -ldflags "-X main.version=v1.2.3" ./cmd/pgcurrent
var version string

// buildVersion reports the version pgcurrent was built as: the release's,
// else the module version the go command recorded (as go install does for
// a tagged version), else "devel".
func buildVersion() string {
	if version != "" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "devel"
}
