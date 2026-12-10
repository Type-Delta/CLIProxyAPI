package gemini

import (
	"github.com/MoeForge/moego/ojson"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/common"
)

// Media helpers live in the shared translator package so protocol adapters can
// use them without importing the Gemini translator package.

func ValidateAntigravityMediaMIMEType(value string) error {
	return translatorcommon.ValidateAntigravityMediaMIMEType(value)
}

func ValidateAntigravityGeminiMedia(request ojson.Result) error {
	return translatorcommon.ValidateAntigravityGeminiMedia(request)
}

func AntigravityInlineDataPart(mimeType, data string) []byte {
	return translatorcommon.AntigravityInlineDataPart(mimeType, data)
}

func NormalizeAntigravityOpenAIFileData(filename, fileData string) (mimeType, data string, ok bool) {
	return translatorcommon.NormalizeAntigravityOpenAIFileData(filename, fileData)
}

func NormalizeAntigravityOpenAIDataURL(value string) (mimeType, data string, ok bool) {
	return translatorcommon.NormalizeAntigravityOpenAIDataURL(value)
}

func AntigravityResponseMediaMIMEType(inline ojson.Result) string {
	return translatorcommon.AntigravityResponseMediaMIMEType(inline)
}

func antigravityMediaMIMEType(media ojson.Result) string {
	if mimeType := media.Get("mimeType").String(); mimeType != "" {
		return mimeType
	}
	return media.Get("mime_type").String()
}
