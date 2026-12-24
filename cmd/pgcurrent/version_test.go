package main

import "testing"

func TestBuildVersion(t *testing.T) {
	t.Cleanup(func() { version = "" })

	version = "v1.2.3"
	if got := buildVersion(); got != "v1.2.3" {
		t.Errorf("buildVersion() = %q with the version set, want v1.2.3", got)
	}
	version = ""
	if got := buildVersion(); got == "" {
		t.Error("buildVersion() is empty without a version set")
	}
}
