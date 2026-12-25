//go:build !windows

package vmagent

import (
	"fmt"
	"os/exec"
	"os/user"
	"strconv"
	"strings"
	"syscall"
)

func configureProc(cmd *exec.Cmd, userSpec string) error {
	attr := &syscall.SysProcAttr{
		Setpgid: true,
	}
	if userSpec != "" {
		cred, err := lookupCredential(userSpec)
		if err != nil {
			return fmt.Errorf("resolve user %q: %w", userSpec, err)
		}
		attr.Credential = cred
	}
	cmd.SysProcAttr = attr
	return nil
}

func killProcessTree(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
}

func lookupCredential(spec string) (*syscall.Credential, error) {
	userPart, groupPart, hasGroup := strings.Cut(spec, ":")
	var uid, gid uint64
	if parsed, err := strconv.ParseUint(userPart, 10, 32); err == nil {
		uid = parsed
		if !hasGroup {
			gid = parsed
		}
	} else {
		u, err := user.Lookup(userPart)
		if err != nil {
			return nil, err
		}
		uid, err = strconv.ParseUint(u.Uid, 10, 32)
		if err != nil {
			return nil, err
		}
		if !hasGroup {
			gid, err = strconv.ParseUint(u.Gid, 10, 32)
			if err != nil {
				return nil, err
			}
		}
	}
	if hasGroup && groupPart != "" {
		if parsed, err := strconv.ParseUint(groupPart, 10, 32); err == nil {
			gid = parsed
		} else {
			g, err := user.LookupGroup(groupPart)
			if err != nil {
				return nil, err
			}
			gid, err = strconv.ParseUint(g.Gid, 10, 32)
			if err != nil {
				return nil, err
			}
		}
	}
	return &syscall.Credential{
		Uid: uint32(uid),
		Gid: uint32(gid),
	}, nil
}
