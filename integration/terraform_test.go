//go:build integration || elasticsearch

package integration

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func buildTerraformProvider(t *testing.T) string {
	t.Helper()
	providerDirectory := t.TempDir()
	providerBinary := filepath.Join(providerDirectory, "terraform-provider-temporal-ns")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", providerBinary, "..")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build provider: %v\n%s", err, output)
	}

	cliConfigPath := filepath.Join(providerDirectory, "dev.tfrc")
	writeFile(t, cliConfigPath, fmt.Sprintf(`
provider_installation {
  dev_overrides {
    "chanric/temporal-ns" = %q
  }
  direct {}
}
`, filepath.ToSlash(providerDirectory)))

	return cliConfigPath
}

func runTerraformCommand(ctx context.Context, timeout time.Duration, binary, cliConfigPath, directory string, args ...string) (string, int, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	command := exec.CommandContext(ctx, binary, append(args, "-no-color")...)
	command.Dir = directory
	environment := slices.DeleteFunc(command.Environ(), func(entry string) bool {
		name, _, _ := strings.Cut(entry, "=")
		return strings.HasPrefix(name, "TF_CLI_ARGS") || strings.HasPrefix(name, "TF_VAR_") ||
			name == "TF_DATA_DIR" || name == "TF_WORKSPACE"
	})
	command.Env = append(environment, "TF_CLI_CONFIG_FILE="+cliConfigPath, "TF_IN_AUTOMATION=1", "TEMPORAL_API_KEY=")
	output, err := command.CombinedOutput()
	return string(output), command.ProcessState.ExitCode(), err
}

func findBinary(t *testing.T, environmentVariable, defaultBinary string) string {
	t.Helper()
	binary := os.Getenv(environmentVariable)
	if binary == "" {
		binary = defaultBinary
	}
	path, err := exec.LookPath(binary)
	if err != nil {
		t.Fatalf("find %s: %v. Set %s to its executable path", defaultBinary, err, environmentVariable)
	}
	return path
}

func writeFile(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}
