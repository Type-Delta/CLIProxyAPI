package cmd

import (
	"context"
	"fmt"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v8/sdk/auth"
	log "github.com/sirupsen/logrus"
)

func DoOpenDesignLogin(cfg *config.Config, options *LoginOptions) {
	if options == nil {
		options = &LoginOptions{}
	}
	if options.Prompt == nil {
		options.Prompt = defaultProjectPrompt()
	}
	record, path, err := newAuthManager().Login(context.Background(), "opendesign", cfg, &sdkAuth.LoginOptions{NoBrowser: options.NoBrowser, Metadata: map[string]string{}, Prompt: options.Prompt, ProxyURL: options.ProxyURL})
	if err != nil {
		log.Errorf("OpenDesign authentication failed: %v", err)
		return
	}
	if path != "" {
		fmt.Printf("Authentication saved to %s\n", path)
	}
	if record != nil && record.Label != "" {
		fmt.Printf("Authenticated as %s\n", record.Label)
	}
	fmt.Println("OpenDesign authentication successful!")
}
