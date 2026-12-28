package config

import (
	"reflect"
	"slices"
	"strings"
)

// ChangedSettings names the settings that differ between two configurations, spelled as in the
// v8 file. It never returns values, and stops at lists and maps, whose keys can be names the
// operator chose.
func ChangedSettings(old, next *Config) []string {
	if old == nil || next == nil {
		return nil
	}
	var changed []string
	var walk func(before, after reflect.Value, path string)
	walk = func(before, after reflect.Value, path string) {
		if before.Kind() == reflect.Pointer && !before.IsNil() && !after.IsNil() {
			before, after = before.Elem(), after.Elem()
		}
		if before.Kind() != reflect.Struct {
			empty := (before.Kind() == reflect.Slice || before.Kind() == reflect.Map) && before.Len() == 0 && after.Len() == 0
			if !empty && !reflect.DeepEqual(before.Interface(), after.Interface()) {
				changed = append(changed, v8SettingName(path))
			}
			return
		}
		for i := range before.NumField() {
			field := before.Type().Field(i)
			tag, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
			if tag == "-" || !field.IsExported() {
				continue
			}
			child := path
			if !field.Anonymous {
				if tag == "" {
					tag = strings.ToLower(field.Name)
				}
				child = strings.TrimPrefix(path+"."+tag, ".")
			}
			walk(before.Field(i), after.Field(i), child)
		}
	}
	walk(reflect.ValueOf(old).Elem(), reflect.ValueOf(next).Elem(), "")
	slices.Sort(changed)
	return slices.Compact(changed)
}

func v8SettingName(path string) string {
	for _, known := range v8Paths {
		if known.old == path {
			return known.current
		}
	}
	for _, family := range v8KeyFamilies {
		if family.old == path {
			return "api-keys." + family.current
		}
	}
	return path
}
