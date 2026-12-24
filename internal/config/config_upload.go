package config

import (
	"bytes"
	"errors"

	"gopkg.in/yaml.v3"
)

var errManagementKeyType = errors.New("remote management key in config stream must be a scalar")
var errPlaintextManagementAlias = errors.New("plaintext remote management key is retained by a YAML alias")

// ValidateConfigSave checks that rewriting a plaintext management setting leaves
// a parseable stream. Local edits may still set a new plaintext key.
func ValidateConfigSave(original, replacement []byte) error {
	if bytes.Equal(original, replacement) {
		return nil
	}
	// Allow repairs even if only the original prefix can be parsed.
	docs, _ := decodeConfigStream(original)
	secrets, _ := inspectConfigSecrets(docs)
	if len(secrets) == 0 {
		return nil
	}
	_, err := decodeConfigStream(replacement)
	return err
}

// verifyStartupRewrite checks that a startup rewrite removed plaintext from the
// management settings that required it. Matching text elsewhere is unrelated.
func verifyStartupRewrite(original []*yaml.Node, prepared []byte) error {
	secrets, malformed := inspectConfigSecrets(original)
	if malformed {
		return errManagementKeyType
	}
	if len(secrets) == 0 {
		return nil
	}
	if managementSecretUsesPlaintextAlias(original) {
		return errPlaintextManagementAlias
	}
	docs, err := decodeConfigStream(prepared)
	if err != nil {
		return err
	}
	return verifyConfigUpload(docs)
}

// verifyConfigUpload rejects plaintext values remaining in management settings.
// It intentionally does not scan unrelated YAML text, comments, or documents.
func verifyConfigUpload(docs []*yaml.Node) error {
	secrets, malformed := inspectConfigSecrets(docs)
	if malformed {
		return errManagementKeyType
	}
	if len(secrets) != 0 {
		return errors.New("plaintext remote management key is still set in the config stream")
	}
	return nil
}

// managementSecretUsesPlaintextAlias detects a rewrite that would replace an
// alias at the management setting while leaving its plaintext source elsewhere.
func managementSecretUsesPlaintextAlias(docs []*yaml.Node) bool {
	found := false
	for _, doc := range docs {
		if doc == nil || len(doc.Content) == 0 {
			continue
		}
		for _, path := range managementSecretPaths {
			visitConfigEntries(doc.Content[0], path[0], func(_, mapping *yaml.Node) bool {
				return visitConfigEntries(mapping, "keys", func(_, raw *yaml.Node) bool {
					list := derefConfigNode(raw)
					if list.Kind != yaml.SequenceNode {
						return true
					}
					if raw.Kind == yaml.AliasNode {
						for _, entry := range list.Content {
							valueNode := effectiveConfigValue(entry, path[1])
							if valueNode != nil && valueNode.Kind == yaml.ScalarNode && !isConfigNullScalar(valueNode) && valueNode.Value != "" && !looksLikeBcrypt(configScalarString(valueNode)) {
								found = true
								return false
							}
						}
					}
					for _, entry := range list.Content {
						visitConfigEntries(entry, path[1], func(_, keyRaw *yaml.Node) bool {
							if keyRaw == nil || keyRaw.Kind != yaml.AliasNode {
								return true
							}
							resolved := derefConfigNode(keyRaw)
							if resolved.Kind != yaml.ScalarNode || isConfigNullScalar(resolved) {
								return true
							}
							value := configScalarString(resolved)
							if value != "" && !looksLikeBcrypt(value) {
								found = true
								return false
							}
							return true
						})
						if found {
							break
						}
					}
					return !found
				})
			})
			if found {
				return true
			}
		}
	}
	return found
}

// inspectConfigSecrets collects plaintext values of management settings, including
// scoped keys, and reports settings that are not scalars.
func inspectConfigSecrets(docs []*yaml.Node) (map[string]bool, bool) {
	candidates := make(map[string]bool)
	malformed := false
	for _, doc := range docs {
		for _, path := range managementSecretPaths {
			visitConfigEntries(doc.Content[0], path[0], func(_, mapping *yaml.Node) bool {
				inspectSecret := func(_, raw *yaml.Node) bool {
					node := derefConfigNode(raw)
					if node.Kind != yaml.ScalarNode {
						malformed = true
					} else if !isConfigNullScalar(node) {
						value := configScalarString(node)
						if value != "" && !((node.ShortTag() == "!!str" || node.ShortTag() == "!!binary") && looksLikeBcrypt(value)) {
							candidates[node.Value] = true
							candidates[value] = true
						}
					}
					return true
				}
				visitConfigEntries(mapping, path[1], inspectSecret)
				visitConfigEntries(mapping, "keys", func(_, raw *yaml.Node) bool {
					list := derefConfigNode(raw)
					if list.Kind == yaml.SequenceNode {
						for _, entry := range list.Content {
							visitConfigEntries(entry, path[1], inspectSecret)
						}
					}
					return true
				})
				return true
			})
		}
	}
	return candidates, malformed
}

func isConfigNullScalar(node *yaml.Node) bool {
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!null" {
		return false
	}
	// A merge can hide a scalar with an explicit tag and an invalid value
	// from the YAML decoder. Do not treat its tag as proof that it is null.
	var value any
	return node.Decode(&value) == nil && value == nil
}
