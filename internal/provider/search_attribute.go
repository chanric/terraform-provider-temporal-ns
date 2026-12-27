package provider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
)

var (
	_ resource.ResourceWithConfigure      = &searchAttributeResource{}
	_ resource.ResourceWithValidateConfig = &searchAttributeResource{}
	_ resource.ResourceWithImportState    = &searchAttributeResource{}

	searchAttributeTypes = []enumspb.IndexedValueType{
		enumspb.INDEXED_VALUE_TYPE_BOOL, enumspb.INDEXED_VALUE_TYPE_DATETIME, enumspb.INDEXED_VALUE_TYPE_DOUBLE,
		enumspb.INDEXED_VALUE_TYPE_INT, enumspb.INDEXED_VALUE_TYPE_KEYWORD, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
		enumspb.INDEXED_VALUE_TYPE_TEXT,
	}
)

type searchAttributeResource struct {
	namespace       string
	operatorService operatorservice.OperatorServiceClient
}

type searchAttributeModel struct {
	Name types.String `tfsdk:"name"`
	Type types.String `tfsdk:"type"`
}

func (*searchAttributeResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_search_attribute"
}

func (*searchAttributeResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "A custom search attribute in a self-hosted Namespace. With Elasticsearch, search attributes can be shared by the whole cluster, so removing one can affect other Namespaces. For Temporal Cloud, use temporalcloud_namespace_search_attribute from the Temporal Cloud provider.",
		Attributes: map[string]schema.Attribute{
			"name": schema.StringAttribute{
				Required: true, Description: "Name of the search attribute. Changing it replaces the search attribute.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"type": schema.StringAttribute{
				Required: true, Description: "Type of the search attribute. One of Bool, Datetime, Double, Int, Keyword, KeywordList, or Text. Changing it replaces the search attribute.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
		},
	}
}

func (r *searchAttributeResource) Configure(_ context.Context, request resource.ConfigureRequest, response *resource.ConfigureResponse) {
	if request.ProviderData == nil {
		return
	}
	resourceData, ok := request.ProviderData.(temporalResourceData)
	if !ok {
		response.Diagnostics.AddError("Invalid provider configuration", "A Temporal client and Namespace are required.")
		return
	}
	r.namespace = resourceData.namespace
	r.operatorService = resourceData.temporalClient.OperatorService()
}

func (*searchAttributeResource) ValidateConfig(ctx context.Context, request resource.ValidateConfigRequest, response *resource.ValidateConfigResponse) {
	var typeName types.String
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("type"), &typeName)...)
	if response.Diagnostics.HasError() || typeName.IsUnknown() {
		return
	}
	if _, err := parseSearchAttributeType(typeName.ValueString()); err != nil {
		response.Diagnostics.AddAttributeError(path.Root("type"), "Invalid search attribute type", err.Error())
	}
}

func (r *searchAttributeResource) Create(ctx context.Context, request resource.CreateRequest, response *resource.CreateResponse) {
	var plannedAttribute searchAttributeModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedAttribute)...)
	if response.Diagnostics.HasError() {
		return
	}
	name := plannedAttribute.Name.ValueString()
	attributeType, err := parseSearchAttributeType(plannedAttribute.Type.ValueString())
	if err != nil {
		response.Diagnostics.AddError("Invalid search attribute type", err.Error())
		return
	}
	// Temporal reports success when the name is taken, even with a different type.
	existingType, err := r.registeredType(ctx, name)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal search attributes", err.Error())
		return
	}
	if existingType != enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED {
		response.Diagnostics.AddError("Temporal search attribute already exists",
			fmt.Sprintf("%s is already registered with type %s. Import it to manage it with Terraform.", name, existingType))
		return
	}
	_, err = r.operatorService.AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		Namespace:        r.namespace,
		SearchAttributes: map[string]enumspb.IndexedValueType{name: attributeType},
	})
	if err != nil {
		response.Diagnostics.AddError("Create Temporal search attribute", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedAttribute)...)
	if err := r.waitForType(ctx, name, attributeType); err != nil {
		response.Diagnostics.AddError("Wait for Temporal search attribute", err.Error())
	}
}

func (r *searchAttributeResource) Read(ctx context.Context, request resource.ReadRequest, response *resource.ReadResponse) {
	var stateAttribute searchAttributeModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateAttribute)...)
	if response.Diagnostics.HasError() {
		return
	}
	attributeType, err := r.registeredType(ctx, stateAttribute.Name.ValueString())
	if err != nil {
		response.Diagnostics.AddError("Read Temporal search attribute", err.Error())
		return
	}
	if attributeType == enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED {
		response.State.RemoveResource(ctx)
		return
	}
	stateAttribute.Type = types.StringValue(attributeType.String())
	response.Diagnostics.Append(response.State.Set(ctx, &stateAttribute)...)
}

func (*searchAttributeResource) Update(_ context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	// Every field requires replacement.
	response.State.Raw = request.Plan.Raw
}

func (r *searchAttributeResource) Delete(ctx context.Context, request resource.DeleteRequest, response *resource.DeleteResponse) {
	var stateAttribute searchAttributeModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateAttribute)...)
	if response.Diagnostics.HasError() {
		return
	}
	name := stateAttribute.Name.ValueString()
	attributeType, err := r.registeredType(ctx, name)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal search attribute before delete", err.Error())
		return
	}
	if attributeType == enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED {
		return
	}
	_, err = r.operatorService.RemoveSearchAttributes(ctx, &operatorservice.RemoveSearchAttributesRequest{
		Namespace:        r.namespace,
		SearchAttributes: []string{name},
	})
	if err != nil {
		response.Diagnostics.AddError("Delete Temporal search attribute", err.Error())
		return
	}
	if err := r.waitForType(ctx, name, enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED); err != nil {
		response.Diagnostics.AddError("Wait for Temporal search attribute removal", err.Error())
	}
}

func (*searchAttributeResource) ImportState(ctx context.Context, request resource.ImportStateRequest, response *resource.ImportStateResponse) {
	resource.ImportStatePassthroughID(ctx, path.Root("name"), request, response)
}

// registeredType returns the type of a custom search attribute, or unspecified when it isn't registered.
func (r *searchAttributeResource) registeredType(ctx context.Context, name string) (enumspb.IndexedValueType, error) {
	response, err := r.operatorService.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: r.namespace})
	if err != nil {
		return enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED, err
	}
	return response.GetCustomAttributes()[name], nil
}

// waitForType waits until Temporal lists the search attribute with the given type. Unspecified waits for its removal.
// Temporal reads search attributes from a Namespace cache that lags behind changes.
func (r *searchAttributeResource) waitForType(ctx context.Context, name string, expected enumspb.IndexedValueType) error {
	deadline, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		actual, err := r.registeredType(deadline, name)
		if err == nil && actual == expected {
			return nil
		}
		select {
		case <-deadline.Done():
			if err != nil {
				return err
			}
			return fmt.Errorf("timed out while Temporal applied the change to %s", name)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func parseSearchAttributeType(name string) (enumspb.IndexedValueType, error) {
	index := slices.IndexFunc(searchAttributeTypes, func(attributeType enumspb.IndexedValueType) bool {
		return attributeType.String() == name
	})
	if index < 0 {
		names := make([]string, len(searchAttributeTypes))
		for i, attributeType := range searchAttributeTypes {
			names[i] = attributeType.String()
		}
		return enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED, fmt.Errorf("type must be one of %s", strings.Join(names, ", "))
	}
	return searchAttributeTypes[index], nil
}
