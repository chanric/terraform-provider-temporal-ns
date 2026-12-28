//go:build elasticsearch

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const esAttributeMapConfig = `
variable "attributes" {
  type = map(string)
}
resource "temporalns_search_attribute" "test" {
  for_each = var.attributes
  name     = each.key
  type     = each.value
}
`

func TestElasticsearchSearchAttributes(t *testing.T) {
	cluster := startElasticsearchCluster(t)
	terraformBinary := findBinary(t, "TF_ACC_TERRAFORM_PATH", "terraform")
	cliConfig := buildTerraformProvider(t)
	configure := func(t *testing.T, config string) esTerraform {
		t.Helper()
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "main.tf"), fmt.Sprintf(`
terraform {
  required_providers {
    temporalns = { source = "chanric/temporal-ns" }
  }
}
provider "temporalns" {
  endpoint  = %q
  namespace = %q
  api_key   = ""
}
`, cluster.address, esNamespace)+config)
		return esTerraform{terraformBinary, cliConfig, dir}
	}

	t.Run("Lifecycle", func(t *testing.T) {
		want := map[string]enumspb.IndexedValueType{
			"TfesLifeBool":        enumspb.INDEXED_VALUE_TYPE_BOOL,
			"TfesLifeDatetime":    enumspb.INDEXED_VALUE_TYPE_DATETIME,
			"TfesLifeDouble":      enumspb.INDEXED_VALUE_TYPE_DOUBLE,
			"TfesLifeInt":         enumspb.INDEXED_VALUE_TYPE_INT,
			"TfesLifeKeyword":     enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			"TfesLifeKeywordList": enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
			"TfesLifeText":        enumspb.INDEXED_VALUE_TYPE_TEXT,
		}
		tf := configure(t, esAttributeMapConfig)
		variable := esAttributeVariable(want)
		tf.run(t, 0, "apply", "-auto-approve", variable)
		cluster.checkAttributes(t, esNamespace, "TfesLife", want)
		tf.run(t, 0, "plan", "-detailed-exitcode", variable)

		addresses := make([]string, 0, len(want))
		for _, name := range slices.Sorted(maps.Keys(want)) {
			addresses = append(addresses, esAttributeAddress(name))
		}
		tf.run(t, 0, append([]string{"state", "rm"}, addresses...)...)
		for _, name := range slices.Sorted(maps.Keys(want)) {
			tf.run(t, 0, "import", variable, esAttributeAddress(name), name)
		}
		tf.run(t, 0, "plan", "-detailed-exitcode", variable)
		t.Logf("Created, planned without changes, and re-imported all types: %v", want)
		tf.run(t, 0, "destroy", "-auto-approve", variable)
		cluster.checkAttributes(t, esNamespace, "TfesLife", nil)
		t.Log("ListSearchAttributes confirmed all seven removed")
	})

	t.Run("TypeChangePlan", func(t *testing.T) {
		tf := configure(t, `
variable "attribute_type" {
  type    = string
  default = "Keyword"
}
variable "unknown_type" {
  type    = bool
  default = false
}
variable "unknown_name" {
  type    = bool
  default = false
}
resource "terraform_data" "pending_type" {
  count = var.unknown_type ? 1 : 0
  input = var.attribute_type
}
resource "terraform_data" "pending_name" {
  count = var.unknown_name ? 1 : 0
  input = "TfesGuard"
}
resource "temporalns_search_attribute" "test" {
  name = var.unknown_name ? terraform_data.pending_name[0].output : "TfesGuard"
  type = var.unknown_type ? terraform_data.pending_type[0].output : var.attribute_type
}
`)
		tf.run(t, 0, "apply", "-auto-approve")
		want := map[string]enumspb.IndexedValueType{"TfesGuard": enumspb.INDEXED_VALUE_TYPE_KEYWORD}
		for _, tc := range []struct {
			name, attributeType, flag, diagnostic string
		}{
			{"Known", "Int", "", "Unsupported search attribute type change"},
			{"UnknownType", "Int", "-var=unknown_type=true", "Unknown search attribute change"},
			{"UnknownName", "Int", "-var=unknown_name=true", "Unknown search attribute change"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				args := []string{"plan", "-detailed-exitcode", "-var=attribute_type=" + tc.attributeType}
				if tc.flag != "" {
					args = append(args, tc.flag)
				}
				out := tf.run(t, 1, args...)
				esRequireOutput(t, out, tc.diagnostic)
				cluster.checkAttributes(t, esNamespace, "TfesGuard", want)
				t.Logf("Plan for %s exited 1 with %q. ListSearchAttributes still reports Keyword", tc.attributeType, tc.diagnostic)
			})
		}
		// Elasticsearch stores Keyword and KeywordList the same way.
		tf.run(t, 0, "apply", "-auto-approve", "-var=attribute_type=KeywordList")
		cluster.checkAttributes(t, esNamespace, "TfesGuard", map[string]enumspb.IndexedValueType{"TfesGuard": enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST})
		tf.run(t, 0, "plan", "-detailed-exitcode", "-var=attribute_type=KeywordList")
		tf.run(t, 0, "destroy", "-auto-approve", "-var=attribute_type=KeywordList")
	})

	t.Run("TypeChangeThroughAPI", func(t *testing.T) {
		t.Run("KeywordToInt", func(t *testing.T) {
			checkElasticsearchTypeChange(t, cluster)
		})
		t.Run("KeywordToKeywordList", func(t *testing.T) {
			checkElasticsearchKeywordListChange(t, cluster)
		})
	})

	t.Run("MixedApply", func(t *testing.T) {
		tf := configure(t, esAttributeMapConfig)
		for round := 0; round <= 10; round++ {
			want := map[string]enumspb.IndexedValueType{
				fmt.Sprintf("TfesMixed%02dKeyword", round): enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				fmt.Sprintf("TfesMixed%02dInt", round):     enumspb.INDEXED_VALUE_TYPE_INT,
				fmt.Sprintf("TfesMixed%02dBool", round):    enumspb.INDEXED_VALUE_TYPE_BOOL,
			}
			t.Run(fmt.Sprintf("Round%02d", round), func(t *testing.T) {
				output := tf.run(t, 0, "apply", "-auto-approve", "-parallelism=10", esAttributeVariable(want))
				cluster.checkAttributes(t, esNamespace, "TfesMixed", want)
				if round > 0 {
					esRequireOutput(t, output, "3 added, 0 changed, 3 destroyed")
					t.Logf("3 added, 3 destroyed. ListSearchAttributes returned only %v", want)
				}
			})
		}
		tf.run(t, 0, "destroy", "-auto-approve", "-var=attributes={}")
		cluster.checkAttributes(t, esNamespace, "TfesMixed", nil)
	})

	t.Run("ScheduleSameApply", func(t *testing.T) {
		w := worker.New(cluster.temporal, "tfes-schedule-queue", worker.Options{})
		w.RegisterWorkflowWithOptions(func(workflow.Context) error { return nil }, workflow.RegisterOptions{Name: "TfesWorkflow"})
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Stop)

		for _, tc := range []struct {
			field, name, scheduleID string
			scheduleLabel           bool
		}{
			{"search_attributes_json", "TfesScheduleLabel", "tfes-schedule-label", true},
			{"workflow_search_attributes_json", "TfesWorkflowLabel", "tfes-workflow-label", false},
		} {
			t.Run(tc.field, func(t *testing.T) {
				probe := tc.name + "Probe"
				if err := cluster.addAttributes(t.Context(), map[string]enumspb.IndexedValueType{
					probe: enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				}); err != nil {
					t.Fatal(err)
				}
				// Wait for a fresh frontend cache before testing an attribute that isn't in it.
				cluster.waitForFrontendAttribute(t, probe, enumspb.INDEXED_VALUE_TYPE_KEYWORD)

				tf := configure(t, fmt.Sprintf(`
resource "temporalns_search_attribute" "test" {
  name = %q
  type = "Keyword"
}
resource "temporalns_schedule" "test" {
  schedule_id   = %q
  workflow_id   = %q
  workflow_type = "TfesWorkflow"
  task_queue    = "tfes-schedule-queue"
  intervals     = ["24h"]
  start_paused  = true
  %s = jsonencode({ (temporalns_search_attribute.test.name) = "billing" })
}
`, tc.name, tc.scheduleID, tc.scheduleID, tc.field))
				started := time.Now()
				esRequireOutput(t, tf.run(t, 0, "apply", "-auto-approve"), "2 added, 0 changed, 0 destroyed")
				t.Logf("Created both resources in one apply after %s", time.Since(started).Round(time.Second))
				t.Run("NoChangePlan", func(t *testing.T) {
					tf.run(t, 0, "plan", "-detailed-exitcode")
					t.Log("Second plan had no changes")
				})

				query := fmt.Sprintf(`TemporalScheduledById = %q`, tc.scheduleID)
				labelQuery := tc.name + ` = "billing"`
				if tc.scheduleLabel {
					waitForElasticsearchTest(t, "find Schedule using "+labelQuery, func(ctx context.Context) error {
						result, err := cluster.temporal.WorkflowService().ListSchedules(ctx, &workflowservice.ListSchedulesRequest{
							Namespace: esNamespace, Query: labelQuery,
						})
						if err != nil {
							return err
						}
						for _, entry := range result.GetSchedules() {
							if entry.GetScheduleId() == tc.scheduleID {
								return nil
							}
						}
						return fmt.Errorf("Schedule %s not found", tc.scheduleID)
					})
					t.Logf("ListSchedules(%q) found %s", labelQuery, tc.scheduleID)
				} else {
					query += " AND " + labelQuery
				}

				handle := cluster.temporal.ScheduleClient().GetHandle(t.Context(), tc.scheduleID)
				if err := handle.Trigger(t.Context(), client.ScheduleTriggerOptions{}); err != nil {
					t.Fatal(err)
				}
				waitForElasticsearchTest(t, "find triggered Workflow using "+query, func(ctx context.Context) error {
					result, err := cluster.temporal.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: query})
					if err != nil {
						return err
					}
					for _, execution := range result.GetExecutions() {
						id := execution.GetExecution().GetWorkflowId()
						if strings.HasPrefix(id, tc.scheduleID+"-") && execution.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
							t.Logf("ListWorkflowExecutions(%q) found completed Workflow %s", query, id)
							return nil
						}
					}
					return fmt.Errorf("completed Workflow from %s not found", tc.scheduleID)
				})
				tf.run(t, 0, "destroy", "-auto-approve")
				cluster.removeAttribute(t, esNamespace, probe)
			})
		}
	})

	t.Run("SharedNamespaces", func(t *testing.T) {
		checkElasticsearchNamespaceSharing(t, cluster)
	})

	t.Run("DuplicateDoesNotTakeOwnership", func(t *testing.T) {
		const name = "TfesDuplicate"
		want := map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_KEYWORD}
		if err := cluster.addAttributes(t.Context(), want); err != nil {
			t.Fatal(err)
		}
		cluster.waitForAttributes(t, esNamespace, name, want)
		for _, kind := range []enumspb.IndexedValueType{enumspb.INDEXED_VALUE_TYPE_KEYWORD, enumspb.INDEXED_VALUE_TYPE_TEXT} {
			t.Run(kind.String(), func(t *testing.T) {
				tf := configure(t, esAttributeMapConfig)
				variable := esAttributeVariable(map[string]enumspb.IndexedValueType{name: kind})
				out := tf.run(t, 1, "apply", "-auto-approve", variable)
				esRequireOutput(t, out, "TfesDuplicate is already registered with type Keyword.", "Import it to manage it with Terraform.")
				tf.run(t, 0, "plan", "-detailed-exitcode", "-destroy", variable)
				tf.run(t, 0, "destroy", "-auto-approve", variable)
				cluster.checkAttributes(t, esNamespace, name, want)
				t.Logf("Apply exit 1 for %s, empty destroy plan, and external Keyword registration preserved", kind)
			})
		}
	})
}

type esTerraform struct {
	binary, cliConfig, dir string
}

func (tf esTerraform) run(t *testing.T, want int, args ...string) string {
	t.Helper()
	output, code, err := tf.command(t, args...)
	if code != want {
		t.Fatalf("terraform %s: expected exit %d, got %d (%v)\n%s", strings.Join(args, " "), want, code, err, output)
	}
	return output
}

func (tf esTerraform) command(t *testing.T, args ...string) (string, int, error) {
	return runTerraformCommand(t.Context(), 2*time.Minute, tf.binary, tf.cliConfig, tf.dir, args...)
}

func esRequireOutput(t *testing.T, output string, parts ...string) {
	t.Helper()
	normalized := strings.Join(strings.Fields(output), " ")
	for _, part := range parts {
		if !strings.Contains(normalized, part) {
			t.Fatalf("expected %q in Terraform output:\n%s", part, output)
		}
	}
}

func esAttributeVariable(attributes map[string]enumspb.IndexedValueType) string {
	names := make(map[string]string, len(attributes))
	for name, kind := range attributes {
		names[name] = kind.String()
	}
	value, _ := json.Marshal(names)
	return "-var=attributes=" + string(value)
}

func esAttributeAddress(name string) string {
	return fmt.Sprintf("temporalns_search_attribute.test[%q]", name)
}

func (c elasticsearchCluster) listAttributes(ctx context.Context, namespace, prefix string) (map[string]enumspb.IndexedValueType, error) {
	res, err := c.temporal.OperatorService().ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: namespace})
	if err != nil {
		return nil, err
	}
	got := res.GetCustomAttributes()
	maps.DeleteFunc(got, func(name string, _ enumspb.IndexedValueType) bool {
		return !strings.HasPrefix(name, prefix)
	})
	return got, nil
}

func (c elasticsearchCluster) checkAttributes(t *testing.T, namespace, prefix string, want map[string]enumspb.IndexedValueType) {
	t.Helper()
	got, err := c.listAttributes(t.Context(), namespace, prefix)
	if err != nil || !maps.Equal(got, want) {
		t.Fatalf("ListSearchAttributes(%s) for %s: got %v, want %v, error %v", namespace, prefix, got, want, err)
	}
}

func (c elasticsearchCluster) waitForAttributes(t *testing.T, namespace, prefix string, want map[string]enumspb.IndexedValueType) {
	t.Helper()
	waitForElasticsearchTest(t, "ListSearchAttributes for "+namespace+" and "+prefix, func(ctx context.Context) error {
		got, err := c.listAttributes(ctx, namespace, prefix)
		if err == nil && !maps.Equal(got, want) {
			err = fmt.Errorf("got %v, want %v", got, want)
		}
		return err
	})
}

func (c elasticsearchCluster) frontendAttribute(ctx context.Context, name string) (enumspb.IndexedValueType, error) {
	response, err := c.temporal.WorkflowService().GetSearchAttributes(ctx, &workflowservice.GetSearchAttributesRequest{})
	return response.GetKeys()[name], err
}

func (c elasticsearchCluster) waitForFrontendAttribute(t *testing.T, name string, want enumspb.IndexedValueType) {
	t.Helper()
	waitForElasticsearchTest(t, "WorkflowService.GetSearchAttributes for "+name, func(ctx context.Context) error {
		got, err := c.frontendAttribute(ctx, name)
		if err == nil && got != want {
			err = fmt.Errorf("got %s, want %s", got, want)
		}
		return err
	})
}

func (c elasticsearchCluster) addAttributes(ctx context.Context, attributes map[string]enumspb.IndexedValueType) error {
	_, err := c.temporal.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		Namespace: esNamespace, SearchAttributes: attributes,
	})
	return err
}

func (c elasticsearchCluster) removeAttribute(t *testing.T, namespace, name string) {
	t.Helper()
	_, err := c.temporal.OperatorService().RemoveSearchAttributes(t.Context(), &operatorservice.RemoveSearchAttributesRequest{
		Namespace: namespace, SearchAttributes: []string{name},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkElasticsearchTypeChange(t *testing.T, cluster elasticsearchCluster) {
	const name = "TfesRawTypeChange"
	keyword := map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_KEYWORD}
	integer := map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_INT}
	if err := cluster.addAttributes(t.Context(), keyword); err != nil {
		t.Fatal(err)
	}
	cluster.waitForAttributes(t, esNamespace, name, keyword)
	before := cluster.mappingType(t, name)
	cluster.removeAttribute(t, esNamespace, name)
	cluster.waitForAttributes(t, esNamespace, name, nil)
	after := cluster.mappingType(t, name)
	t.Logf("Elasticsearch mapping for %s before and after RemoveSearchAttributes: %q -> %q", name, before, after)
	err := cluster.addAttributes(t.Context(), integer)
	t.Logf("AddSearchAttributes(%s, Int) after removal: %v", name, err)
	if err == nil || !strings.Contains(err.Error(), "cannot be changed from type [keyword] to [long]") {
		t.Errorf("expected Elasticsearch to reject the incompatible keyword-to-long mapping, got %v", err)
	}
	if before != "keyword" || after != before || cluster.mappingType(t, name) != before {
		t.Errorf("expected Elasticsearch to keep the keyword mapping for %s", name)
	}
	cluster.checkAttributes(t, esNamespace, name, nil)
	if err := cluster.addAttributes(t.Context(), keyword); err != nil {
		t.Fatalf("re-register the original Keyword type: %v", err)
	}
	cluster.waitForAttributes(t, esNamespace, name, keyword)
	t.Log("Re-registering the original Keyword type succeeded")
	cluster.removeAttribute(t, esNamespace, name)
	cluster.waitForAttributes(t, esNamespace, name, nil)
}

func checkElasticsearchKeywordListChange(t *testing.T, cluster elasticsearchCluster) {
	const name = "TfesRawKeywordListChange"
	start := func(workflowID string, attribute temporal.SearchAttributeUpdate) {
		t.Helper()
		_, err := cluster.temporal.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
			ID: workflowID, TaskQueue: "tfes-mapping-check",
			TypedSearchAttributes: temporal.NewSearchAttributes(attribute),
		}, "TfesMappingCheck")
		if err != nil {
			t.Fatalf("start Workflow %s: %v", workflowID, err)
		}
	}
	find := func(query string, ids ...string) {
		t.Helper()
		waitForElasticsearchTest(t, "find Workflows using "+query, func(ctx context.Context) error {
			result, err := cluster.temporal.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: query})
			if err != nil {
				return err
			}
			var found []string
			for _, execution := range result.GetExecutions() {
				found = append(found, execution.GetExecution().GetWorkflowId())
			}
			slices.Sort(found)
			if !slices.Equal(found, ids) {
				return fmt.Errorf("got %v, want %v", found, ids)
			}
			t.Logf("ListWorkflowExecutions(%q) found %v", query, found)
			return nil
		})
	}

	keyword := map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_KEYWORD}
	keywordList := map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST}
	if err := cluster.addAttributes(t.Context(), keyword); err != nil {
		t.Fatal(err)
	}
	cluster.waitForAttributes(t, esNamespace, name, keyword)
	cluster.waitForFrontendAttribute(t, name, enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	start("tfes-mapping-old", temporal.NewSearchAttributeKeyKeyword(name).ValueSet("billing"))
	find(name+` = "billing"`, "tfes-mapping-old")

	before := cluster.mappingType(t, name)
	cluster.removeAttribute(t, esNamespace, name)
	cluster.waitForAttributes(t, esNamespace, name, nil)
	if err := cluster.addAttributes(t.Context(), keywordList); err != nil {
		t.Fatalf("re-register %s as KeywordList: %v", name, err)
	}
	cluster.waitForAttributes(t, esNamespace, name, keywordList)
	cluster.waitForFrontendAttribute(t, name, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST)
	after := cluster.mappingType(t, name)
	if before != "keyword" || after != before {
		t.Errorf("expected keyword mapping before and after re-registration, got %q -> %q", before, after)
	}
	t.Logf("Keyword → KeywordList accepted. Elasticsearch mapping: %q -> %q", before, after)
	start("tfes-mapping-new", temporal.NewSearchAttributeKeyKeywordList(name).ValueSet([]string{"billing", "payments"}))
	find(name+` = "billing"`, "tfes-mapping-new", "tfes-mapping-old")
	find(name+` = "payments"`, "tfes-mapping-new")
	cluster.removeAttribute(t, esNamespace, name)
	cluster.waitForAttributes(t, esNamespace, name, nil)
}

func (c elasticsearchCluster) mappingType(t *testing.T, name string) string {
	t.Helper()
	var result map[string]struct {
		Mappings map[string]struct {
			Mapping map[string]struct{ Type string }
		}
	}
	if err := c.elasticRequest(t.Context(), "GET", "/"+esIndex+"/_mapping/field/"+name, nil, &result); err != nil {
		t.Fatal(err)
	}
	return result[esIndex].Mappings[name].Mapping[name].Type
}

func checkElasticsearchNamespaceSharing(t *testing.T, cluster elasticsearchCluster) {
	const namespace = "tfes-secondary"
	const name = "TfesShared"
	cluster.registerNamespace(t, namespace)
	cluster.checkAttributes(t, namespace, name, nil)
	want := map[string]enumspb.IndexedValueType{name: enumspb.INDEXED_VALUE_TYPE_KEYWORD}
	if err := cluster.addAttributes(t.Context(), want); err != nil {
		t.Fatal(err)
	}
	cluster.waitForAttributes(t, esNamespace, name, want)
	cluster.waitForAttributes(t, namespace, name, want)
	t.Logf("Added %s as Keyword in %s. Listed in %s and %s", name, esNamespace, esNamespace, namespace)
	cluster.removeAttribute(t, namespace, name)
	cluster.waitForAttributes(t, namespace, name, nil)
	cluster.waitForAttributes(t, esNamespace, name, nil)
	t.Logf("Removed %s in %s. Both Namespaces now omit it", name, namespace)
}
