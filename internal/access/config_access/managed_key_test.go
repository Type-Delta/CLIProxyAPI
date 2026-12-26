package configaccess

import (
	"context"
	"net/http"
	"testing"

	sdkaccess "github.com/router-for-me/CLIProxyAPI/v8/sdk/access"
)

func TestManagedKeyAuthenticatesAsItsEntry(t *testing.T) {
	SetManagedKeyResolver(func(token string) (string, bool) { return "cpa-managed:benchmark", token == "temporary" })
	t.Cleanup(func() { SetManagedKeyResolver(nil) })
	provider := newProvider("", []string{"sk-user"})
	for token, want := range map[string]string{"sk-user": "sk-user", "temporary": "cpa-managed:benchmark", "cpa-managed:benchmark": "", "expired": ""} {
		request, _ := http.NewRequest(http.MethodPost, "/", nil)
		request.Header.Set("Authorization", "Bearer "+token)
		result, err := provider.Authenticate(context.Background(), request)
		if want == "" {
			if err == nil {
				t.Errorf("%q was accepted", token)
			}
			continue
		}
		if err != nil || result.Principal != want || result.Provider != sdkaccess.DefaultAccessProviderName {
			t.Errorf("%q: result = %+v, err = %v", token, result, err)
		}
	}
}
