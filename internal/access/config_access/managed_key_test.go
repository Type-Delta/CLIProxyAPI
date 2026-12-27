package configaccess

import (
	"context"
	"net/http"
	"strings"
	"testing"

	sdkaccess "github.com/router-for-me/CLIProxyAPI/v8/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
)

func TestManagedKeyAuthenticatesAsItsEntry(t *testing.T) {
	SetManagedKeyResolver(func(token string) (string, bool) { return "cpa-managed:benchmark", token == "temporary" })
	t.Cleanup(func() { SetManagedKeyResolver(nil) })
	provider := newProvider("", []string{"sk-user"})
	for token, want := range map[string]string{"sk-user": "sk-user", "temporary": "cpa-managed:benchmark", "cpa-managed:benchmark": "", "expired": "",
		"temporary.set-1-1": "cpa-managed:benchmark", "expired.set-1-1": "", "sk-user.set-1-1": ""} {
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
		_, task, _ := strings.Cut(token, ".")
		if info, _ := session.ExtractSessionInfo(request.Header, []byte(`{"contents":[]}`), nil); task != "" && info.SessionID != "agy:"+task || request.Header.Get(TaskHeader) != task {
			t.Errorf("%q: session = %+v", token, info)
		}
	}
}
