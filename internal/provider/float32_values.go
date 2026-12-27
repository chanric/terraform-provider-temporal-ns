package provider

import (
	"strconv"

	"github.com/hashicorp/terraform-plugin-framework/types"
)

// refreshFloat32 returns the value Temporal stores, keeping the configured digits when they round to the same float32.
func refreshFloat32(previous types.Float64, actual float32) types.Float64 {
	if !previous.IsNull() && float32(previous.ValueFloat64()) == actual {
		return previous
	}
	// The shortest decimal turns a stored 0.1 back into 0.1 instead of 0.10000000149011612.
	decimal, err := strconv.ParseFloat(strconv.FormatFloat(float64(actual), 'g', -1, 32), 64)
	if err != nil {
		return types.Float64Value(float64(actual))
	}
	return types.Float64Value(decimal)
}
