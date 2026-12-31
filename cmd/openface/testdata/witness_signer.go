// TestExternalWitness builds this helper so the same process and pipe tests
// run on Windows, macOS and Linux without needing a shell.
package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

func main() {
	cmd := os.Args[0]
	if _, ok := os.LookupEnv("HF_TOKEN"); ok {
		panic("unexpected HF_TOKEN")
	}
	var dirs []string
	switch runtime.GOOS {
	case "windows":
		dirs = []string{"TEMP", "TMP", "APPDATA", "LOCALAPPDATA"}
	case "darwin":
		dirs = []string{"TMPDIR"}
	}
	for _, name := range dirs {
		if os.Getenv(name) != filepath.Dir(cmd) {
			panic("unexpected " + name)
		}
	}
	request, err := io.ReadAll(os.Stdin)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(cmd+".request", request, 0600); err != nil {
		panic(err)
	}
	reply, err := os.ReadFile(cmd + ".reply")
	if err != nil {
		panic(err)
	}
	switch string(reply) {
	case "malformed":
		fmt.Fprintln(os.Stderr, "vault locked")
		return
	case "fail":
		fmt.Fprint(os.Stderr, "discard this", strings.Repeat("x\x00", 50000), "\n\x1b[31mapproval denied")
		os.Exit(3)
	case "silent":
		os.Exit(9)
	}
	os.Stdout.Write(reply)
}
