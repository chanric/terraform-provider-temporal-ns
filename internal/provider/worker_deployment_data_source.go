package provider

import (
	"context"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/datasource/schema"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"go.temporal.io/api/workflowservice/v1"
)

var _ datasource.DataSourceWithConfigure = &workerDeploymentDataSource{}

type workerDeploymentDataSource struct {
	namespace       string
	workflowService workflowservice.WorkflowServiceClient
}

type workerDeploymentDataModel struct {
	Name              types.String                       `tfsdk:"name"`
	CurrentBuildID    types.String                       `tfsdk:"current_build_id"`
	RampingBuildID    types.String                       `tfsdk:"ramping_build_id"`
	RampingPercentage types.Float64                      `tfsdk:"ramping_percentage"`
	Versions          []workerDeploymentVersionDataModel `tfsdk:"versions"`
}

type workerDeploymentVersionDataModel struct {
	BuildID types.String `tfsdk:"build_id"`
	Status  types.String `tfsdk:"status"`
}

func (*workerDeploymentDataSource) Metadata(_ context.Context, request datasource.MetadataRequest, response *datasource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_worker_deployment"
}

func (*workerDeploymentDataSource) Schema(_ context.Context, _ datasource.SchemaRequest, response *datasource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "Looks up an existing Worker Deployment, its routing, and its versions.",
		Attributes: map[string]schema.Attribute{
			"name":               schema.StringAttribute{Required: true, Description: "Name of the Worker Deployment."},
			"current_build_id":   schema.StringAttribute{Computed: true, Description: "Build ID of the Current Version. Null when there is none."},
			"ramping_build_id":   schema.StringAttribute{Computed: true, Description: "Build ID of the Ramping Version. Null when there is none, or when the ramp goes to unversioned Workers."},
			"ramping_percentage": schema.Float64Attribute{Computed: true, Description: "Percentage of new Workflows sent to the ramp. Null when nothing is ramping."},
			"versions": schema.ListNestedAttribute{
				Computed: true, Description: "Versions in the Worker Deployment.",
				NestedObject: schema.NestedAttributeObject{Attributes: map[string]schema.Attribute{
					"build_id": schema.StringAttribute{Computed: true, Description: "Build ID of the version."},
					"status":   schema.StringAttribute{Computed: true, Description: "Status of the version, such as Current, Ramping, Inactive, Draining, or Drained."},
				}},
			},
		},
	}
}

func (d *workerDeploymentDataSource) Configure(_ context.Context, request datasource.ConfigureRequest, response *datasource.ConfigureResponse) {
	if request.ProviderData == nil {
		return
	}
	resourceData, ok := request.ProviderData.(temporalResourceData)
	if !ok {
		response.Diagnostics.AddError("Invalid provider configuration", "A Temporal client and Namespace are required.")
		return
	}
	d.namespace = resourceData.namespace
	d.workflowService = resourceData.temporalClient.WorkflowService()
}

func (d *workerDeploymentDataSource) Read(ctx context.Context, request datasource.ReadRequest, response *datasource.ReadResponse) {
	var deploymentData workerDeploymentDataModel
	response.Diagnostics.Append(request.Config.Get(ctx, &deploymentData)...)
	if response.Diagnostics.HasError() {
		return
	}
	deployment, err := d.workflowService.DescribeWorkerDeployment(ctx, &workflowservice.DescribeWorkerDeploymentRequest{
		Namespace:      d.namespace,
		DeploymentName: deploymentData.Name.ValueString(),
	})
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Worker Deployment", err.Error())
		return
	}
	routing := deployment.GetWorkerDeploymentInfo().GetRoutingConfig()
	if buildID := routing.GetCurrentDeploymentVersion().GetBuildId(); buildID != "" {
		deploymentData.CurrentBuildID = types.StringValue(buildID)
	}
	if buildID := routing.GetRampingDeploymentVersion().GetBuildId(); buildID != "" {
		deploymentData.RampingBuildID = types.StringValue(buildID)
	}
	// A percentage without a Build ID ramps to unversioned Workers.
	if routing.GetRampingDeploymentVersion() != nil || routing.GetRampingVersionPercentage() > 0 {
		deploymentData.RampingPercentage = refreshFloat32(types.Float64Null(), routing.GetRampingVersionPercentage())
	}
	deploymentData.Versions = []workerDeploymentVersionDataModel{}
	for _, version := range deployment.GetWorkerDeploymentInfo().GetVersionSummaries() {
		deploymentData.Versions = append(deploymentData.Versions, workerDeploymentVersionDataModel{
			BuildID: types.StringValue(version.GetDeploymentVersion().GetBuildId()),
			Status:  types.StringValue(version.GetStatus().String()),
		})
	}
	response.Diagnostics.Append(response.State.Set(ctx, &deploymentData)...)
}
