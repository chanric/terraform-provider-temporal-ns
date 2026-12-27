package provider

import (
	"context"
	"crypto/tls"
	"os"
	"sync"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/provider"
	"github.com/hashicorp/terraform-plugin-framework/provider/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type temporalProvider struct {
	version string
}

type temporalResourceData struct {
	namespace      string
	temporalClient client.Client
	// searchAttributeRegistration serializes requests that would otherwise compete for the same storage field.
	searchAttributeRegistration *sync.Mutex
}

type providerConfig struct {
	Endpoint  types.String `tfsdk:"endpoint"`
	Namespace types.String `tfsdk:"namespace"`
	APIKey    types.String `tfsdk:"api_key"`
}

func New(version string) func() provider.Provider {
	return func() provider.Provider {
		return &temporalProvider{version: version}
	}
}

func (p *temporalProvider) Metadata(_ context.Context, _ provider.MetadataRequest, resp *provider.MetadataResponse) {
	resp.TypeName = "temporalns"
	resp.Version = p.version
}

func (p *temporalProvider) Schema(_ context.Context, _ provider.SchemaRequest, resp *provider.SchemaResponse) {
	resp.Schema = schema.Schema{Attributes: map[string]schema.Attribute{
		"endpoint": schema.StringAttribute{
			Required:    true,
			Description: "Temporal gRPC host and port, such as localhost:7233 for local development or my-namespace.a1b2c.tmprl.cloud:7233 for Temporal Cloud.",
		},
		"namespace": schema.StringAttribute{Required: true, Description: "Existing Temporal Namespace."},
		"api_key": schema.StringAttribute{
			Optional:    true,
			Sensitive:   true,
			Description: "Namespace API key. Defaults to TEMPORAL_API_KEY when omitted. Set an empty string for a connection without API-key authentication.",
		},
	}}
}

func (p *temporalProvider) Configure(ctx context.Context, req provider.ConfigureRequest, resp *provider.ConfigureResponse) {
	var config providerConfig
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if config.Endpoint.IsUnknown() || config.Namespace.IsUnknown() {
		// Planning new resources makes no requests. Anything that does gets this error.
		unavailableClient, err := client.NewLazyClient(client.Options{ConnectionOptions: client.ConnectionOptions{
			DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(rejectUnknownConnection)},
		}})
		if err != nil {
			resp.Diagnostics.AddError("Configure Temporal client", err.Error())
			return
		}
		setTemporalClient(resp, config.Namespace.ValueString(), unavailableClient)
		return
	}
	if config.APIKey.IsUnknown() {
		resp.Diagnostics.AddAttributeError(
			path.Root("api_key"), "Unknown Temporal API key",
			"Provide a key known at plan time or omit api_key and set TEMPORAL_API_KEY in the environment.",
		)
		return
	}
	if config.Endpoint.ValueString() == "" || config.Namespace.ValueString() == "" {
		resp.Diagnostics.AddError("Incomplete Temporal configuration", "Set endpoint and namespace to non-empty values.")
		return
	}
	options := client.Options{
		HostPort:  config.Endpoint.ValueString(),
		Namespace: config.Namespace.ValueString(),
	}
	key := os.Getenv("TEMPORAL_API_KEY")
	if !config.APIKey.IsNull() {
		key = config.APIKey.ValueString()
	}
	if key != "" {
		options.Credentials = client.NewAPIKeyStaticCredentials(key)
		options.ConnectionOptions.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	temporalClient, err := client.NewLazyClient(options)
	if err != nil {
		resp.Diagnostics.AddError("Configure Temporal client", err.Error())
		return
	}
	setTemporalClient(resp, options.Namespace, temporalClient)
}

func setTemporalClient(resp *provider.ConfigureResponse, namespace string, temporalClient client.Client) {
	resourceData := temporalResourceData{
		namespace:                   namespace,
		temporalClient:              temporalClient,
		searchAttributeRegistration: &sync.Mutex{},
	}
	resp.ResourceData = resourceData
	resp.DataSourceData = resourceData
}

func rejectUnknownConnection(context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker, ...grpc.CallOption) error {
	return status.Error(codes.FailedPrecondition, "the provider's endpoint and namespace must be known before Terraform can read from Temporal; apply the resources they depend on first")
}

func (p *temporalProvider) Resources(context.Context) []func() resource.Resource {
	return []func() resource.Resource{
		func() resource.Resource { return &scheduleResource{} },
		func() resource.Resource { return &workerDeploymentResource{} },
		func() resource.Resource { return &workerDeploymentVersionResource{} },
		func() resource.Resource { return &workerDeploymentCurrentResource{} },
		func() resource.Resource { return &taskQueueConfigResource{} },
		func() resource.Resource { return &searchAttributeResource{} },
	}
}

func (p *temporalProvider) DataSources(context.Context) []func() datasource.DataSource {
	return []func() datasource.DataSource{
		func() datasource.DataSource { return &workerDeploymentDataSource{} },
	}
}
