package executor

import (
	"context"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

// releaseUsagePlugin frees a named observer's lane. The default manager has a
// fixed number of lanes, so tests must release the ones they register.
func releaseUsagePlugin(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = coreusage.DefaultManager().UnregisterNamed(ctx, name)
}
