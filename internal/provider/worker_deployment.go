package provider

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
)

var (
	_ resource.ResourceWithConfigure   = &workerDeploymentResource{}
	_ resource.ResourceWithImportState = &workerDeploymentResource{}
)

type workerDeploymentConnection struct {
	namespace       string
	workflowService workflowservice.WorkflowServiceClient
}

func (connection *workerDeploymentConnection) Configure(_ context.Context, request resource.ConfigureRequest, response *resource.ConfigureResponse) {
	if request.ProviderData == nil {
		return
	}
	resourceData, ok := request.ProviderData.(temporalResourceData)
	if !ok {
		response.Diagnostics.AddError("Invalid provider configuration", "A Temporal client and Namespace are required.")
		return
	}
	connection.namespace = resourceData.namespace
	connection.workflowService = resourceData.temporalClient.WorkflowService()
}

type workerDeploymentResource struct {
	workerDeploymentConnection
}

type workerDeploymentModel struct {
	Name types.String `tfsdk:"name"`
}

func (*workerDeploymentResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_worker_deployment"
}

func (*workerDeploymentResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "A Temporal Worker Deployment in the configured Namespace.",
		Attributes: map[string]schema.Attribute{
			"name": schema.StringAttribute{
				Optional:    true,
				Computed:    true,
				Description: "Name of the Worker Deployment. Omit to generate worker_deployment_ followed by six characters. Changing a configured name replaces the Deployment.",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
					stringplanmodifier.RequiresReplaceIfConfigured(),
				},
			},
		},
	}
}

func (r *workerDeploymentResource) Create(ctx context.Context, request resource.CreateRequest, response *resource.CreateResponse) {
	var plannedDeployment workerDeploymentModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedDeployment)...)
	if response.Diagnostics.HasError() {
		return
	}
	name := plannedDeployment.Name.ValueString()
	generateName := plannedDeployment.Name.IsUnknown() || plannedDeployment.Name.IsNull()
	if !generateName && !validWorkerDeploymentName(name) {
		response.Diagnostics.AddError("Invalid Temporal Worker Deployment name", "Use a non-empty name without slashes.")
		return
	}

	var err error
	for range 5 {
		if generateName {
			name = "worker_deployment_" + strings.ToLower(rand.Text()[:6])
		}
		_, err = r.workflowService.CreateWorkerDeployment(ctx, &workflowservice.CreateWorkerDeploymentRequest{
			Namespace:      r.namespace,
			DeploymentName: name,
			RequestId:      uuid.NewString(),
		})
		var alreadyExists *serviceerror.AlreadyExists
		if !generateName || !errors.As(err, &alreadyExists) {
			break
		}
	}
	if err != nil {
		response.Diagnostics.AddError("Create Temporal Worker Deployment", err.Error())
		return
	}
	plannedDeployment.Name = types.StringValue(name)
	response.Diagnostics.Append(response.State.Set(ctx, &plannedDeployment)...)
}

func (r *workerDeploymentResource) Read(ctx context.Context, request resource.ReadRequest, response *resource.ReadResponse) {
	var stateDeployment workerDeploymentModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateDeployment)...)
	if response.Diagnostics.HasError() {
		return
	}
	_, err := r.workflowService.DescribeWorkerDeployment(ctx, &workflowservice.DescribeWorkerDeploymentRequest{
		Namespace:      r.namespace,
		DeploymentName: stateDeployment.Name.ValueString(),
	})
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		response.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Worker Deployment", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &stateDeployment)...)
}

func (*workerDeploymentResource) Update(_ context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	// The Deployment's only field requires replacement.
	response.State.Raw = request.Plan.Raw
}

func (r *workerDeploymentResource) Delete(ctx context.Context, request resource.DeleteRequest, response *resource.DeleteResponse) {
	var stateDeployment workerDeploymentModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateDeployment)...)
	if response.Diagnostics.HasError() {
		return
	}
	_, err := r.workflowService.DeleteWorkerDeployment(ctx, &workflowservice.DeleteWorkerDeploymentRequest{
		Namespace:      r.namespace,
		DeploymentName: stateDeployment.Name.ValueString(),
	})
	var notFound *serviceerror.NotFound
	if err != nil && !errors.As(err, &notFound) {
		response.Diagnostics.AddError("Delete Temporal Worker Deployment", err.Error())
	}
}

func (*workerDeploymentResource) ImportState(ctx context.Context, request resource.ImportStateRequest, response *resource.ImportStateResponse) {
	if !validWorkerDeploymentName(request.ID) {
		response.Diagnostics.AddError("Invalid import ID", "Use the Worker Deployment name.")
		return
	}
	resource.ImportStatePassthroughID(ctx, path.Root("name"), request, response)
}

func validWorkerDeploymentName(name string) bool {
	return strings.TrimSpace(name) != "" && !strings.Contains(name, "/")
}
