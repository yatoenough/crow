//go:build !unix

package cron

import "os/exec"

func setProcessGroup(*exec.Cmd) {}
