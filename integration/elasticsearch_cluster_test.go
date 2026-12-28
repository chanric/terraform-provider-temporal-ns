//go:build elasticsearch

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	esTemporalImage = "temporalio/server:1.33.0"
	esAdminImage    = "temporalio/admin-tools:1.33.0"
	esImage         = "elasticsearch:8.5.0"
	esPostgresImage = "postgres:13.5"
	esIndex         = "temporal_visibility_v1"
	esNamespace     = "tfes-primary"
)

type elasticsearchCluster struct {
	address       string
	elasticsearch string
	temporal      client.Client
}

func startElasticsearchCluster(t *testing.T) elasticsearchCluster {
	t.Helper()
	prefix := "tfes-" + uuid.NewString()
	label := "temporalns.elasticsearch=" + prefix
	network := prefix + "-network"
	volume := prefix + "-postgres-data"
	postgres := prefix + "-postgres"
	elasticsearch := prefix + "-elasticsearch"
	admin := prefix + "-admin"
	server := prefix + "-server"
	t.Logf("Docker resource prefix: %s", prefix)

	t.Cleanup(func() {
		for _, args := range [][]string{{"container", "ls", "-aq"}, {"network", "ls", "-q"}, {"volume", "ls", "-q"}} {
			output, err := dockerOutput(context.Background(), append(args, "--filter", "label="+label)...)
			if err != nil || strings.TrimSpace(output) != "" {
				t.Errorf("verify cleanup of %s %ss: %v %s", prefix, args[0], err, output)
				return
			}
		}
		t.Logf("Verified cleanup of %s Docker resources", prefix)
	})
	create := func(resource, name string, args ...string) {
		t.Helper()
		docker(t, args...)
		t.Cleanup(func() {
			remove := []string{resource, "rm"}
			if resource == "container" {
				remove = append(remove, "-f")
			}
			if _, err := dockerOutput(context.Background(), append(remove, name)...); err != nil {
				t.Error(err)
			}
		})
	}
	create("network", network, "network", "create", "--label", label, network)
	create("volume", volume, "volume", "create", "--label", label, volume)
	ready := false
	run := func(name string, args ...string) {
		t.Helper()
		create("container", name, append([]string{"create", "--pull=never", "--name", name,
			"--label", label, "--network", network}, args...)...)
		t.Cleanup(func() {
			if !ready {
				logs, _ := dockerOutput(context.Background(), "logs", "--tail", "30", name)
				t.Logf("%s tail:\n%s", name, logs)
			}
		})
		docker(t, "start", name)
	}
	run(postgres, "-e", "POSTGRES_USER=temporal", "-e", "POSTGRES_PASSWORD=temporal",
		"--mount", "type=volume,src="+volume+",dst=/var/lib/postgresql/data", esPostgresImage)
	run(elasticsearch, "--publish", "127.0.0.1::9200", "-e", "discovery.type=single-node",
		"-e", "xpack.security.enabled=false", "-e", "ES_JAVA_OPTS=-Xms512m -Xmx512m", esImage)
	run(admin, esAdminImage)

	cluster := elasticsearchCluster{elasticsearch: "http://" + dockerAddress(t, elasticsearch, "9200")}
	waitForElasticsearchTest(t, "PostgreSQL readiness", func(ctx context.Context) error {
		_, err := dockerOutput(ctx, "exec", postgres, "pg_isready", "-h", "127.0.0.1", "-U", "temporal")
		return err
	})
	t.Log(strings.TrimSpace(docker(t, "exec", postgres, "postgres", "--version")))
	docker(t, "exec", "-e", "SQL_HOST="+postgres, "-e", "SQL_PORT=5432", "-e", "SQL_PLUGIN=postgres12",
		"-e", "SQL_USER=temporal", "-e", "SQL_PASSWORD=temporal", admin, "sh", "-ec",
		"temporal-sql-tool setup-schema -v 0.0 && temporal-sql-tool update-schema -d /etc/temporal/schema/postgresql/v12/temporal/versioned")

	var info struct {
		Version struct{ Number string }
	}
	waitForElasticsearchTest(t, "Elasticsearch readiness", func(ctx context.Context) error {
		return cluster.elasticRequest(ctx, http.MethodGet, "/", nil, &info)
	})
	t.Logf("Elasticsearch version: %s", info.Version.Number)
	template := docker(t, "exec", admin, "cat", "/etc/temporal/schema/elasticsearch/visibility/index_template_v7.json")
	if err := cluster.elasticRequest(t.Context(), http.MethodPut, "/_template/temporal_visibility_v1", []byte(template), nil); err != nil {
		t.Fatal(err)
	}
	if err := cluster.elasticRequest(t.Context(), http.MethodPut, "/"+esIndex, []byte("{}"), nil); err != nil {
		t.Fatal(err)
	}

	configFile := filepath.Join(t.TempDir(), "server.yaml")
	writeFile(t, configFile, fmt.Sprintf(`
log:
  level: info
global:
  membership:
    broadcastAddress: 127.0.0.1
services:
  frontend:
    rpc:
      grpcPort: 7233
      membershipPort: 6933
      bindOnIP: 0.0.0.0
  history:
    rpc:
      grpcPort: 7234
      membershipPort: 6934
      bindOnIP: 0.0.0.0
  matching:
    rpc:
      grpcPort: 7235
      membershipPort: 6935
      bindOnIP: 0.0.0.0
  worker:
    rpc:
      grpcPort: 7239
      membershipPort: 6939
      bindOnIP: 0.0.0.0
clusterMetadata:
  failoverVersionIncrement: 10
  masterClusterName: active
  currentClusterName: active
  clusterInformation:
    active:
      enabled: true
      initialFailoverVersion: 1
      rpcAddress: 127.0.0.1:7233
persistence:
  defaultStore: postgres
  visibilityStore: elasticsearch
  numHistoryShards: 4
  datastores:
    postgres:
      sql:
        pluginName: postgres12
        databaseName: temporal
        connectAddr: %s:5432
        connectProtocol: tcp
        user: temporal
        password: temporal
    elasticsearch:
      elasticsearch:
        version: v7
        url:
          scheme: http
          host: %s:9200
        indices:
          visibility: %s
`, postgres, elasticsearch, esIndex))
	run(server, "--publish", "127.0.0.1::7233", "-e", "BIND_ON_IP=0.0.0.0", "-e", "TEMPORAL_ALLOW_NO_AUTH=true",
		"-e", "TEMPORAL_SERVER_CONFIG_FILE_PATH=/etc/temporal/server.yaml",
		"--mount", "type=bind,src="+configFile+",dst=/etc/temporal/server.yaml,readonly", esTemporalImage)
	cluster.address = dockerAddress(t, server, "7233")
	temporalClient, err := client.NewLazyClient(client.Options{HostPort: cluster.address, Namespace: esNamespace})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(temporalClient.Close)
	cluster.temporal = temporalClient
	var clusterInfo *workflowservice.GetClusterInfoResponse
	waitForElasticsearchTest(t, "Temporal GetClusterInfo", func(ctx context.Context) error {
		var err error
		clusterInfo, err = temporalClient.WorkflowService().GetClusterInfo(ctx, &workflowservice.GetClusterInfoRequest{})
		return err
	})
	t.Logf("GetClusterInfo: server_version=%q persistence_store=%q visibility_store=%q",
		clusterInfo.GetServerVersion(), clusterInfo.GetPersistenceStore(), clusterInfo.GetVisibilityStore())
	if !strings.Contains(clusterInfo.GetVisibilityStore(), "elasticsearch") {
		t.Fatalf("expected Elasticsearch visibility, got %q", clusterInfo.GetVisibilityStore())
	}
	cluster.registerNamespace(t, esNamespace)
	ready = true
	return cluster
}

func (c elasticsearchCluster) registerNamespace(t *testing.T, namespace string) {
	t.Helper()
	_, err := c.temporal.WorkflowService().RegisterNamespace(t.Context(), &workflowservice.RegisterNamespaceRequest{
		Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForElasticsearchTest(t, "Namespace "+namespace, func(ctx context.Context) error {
		_, err := c.temporal.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
		return err
	})
}

func dockerAddress(t *testing.T, container, port string) string {
	t.Helper()
	address := strings.TrimSpace(docker(t, "port", container, port+"/tcp"))
	if !strings.HasPrefix(address, "127.0.0.1:") {
		t.Fatalf("%s has unexpected port binding %q", container, address)
	}
	return address
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	output, err := dockerOutput(t.Context(), args...)
	if err != nil {
		t.Fatal(err)
	}
	return output
}

func dockerOutput(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("docker %s: %w\n%s", strings.Join(args, " "), err, output)
	}
	return string(output), nil
}

func (c elasticsearchCluster) elasticRequest(ctx context.Context, method, path string, body []byte, result any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.elasticsearch+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		message, _ := io.ReadAll(res.Body)
		return fmt.Errorf("Elasticsearch %s %s: %s: %s", method, path, res.Status, message)
	}
	if result != nil {
		return json.NewDecoder(res.Body).Decode(result)
	}
	return nil
}

func waitForElasticsearchTest(t *testing.T, description string, check func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := check(attempt)
		cancel()
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", description, err)
		case <-ticker.C:
		}
	}
}
