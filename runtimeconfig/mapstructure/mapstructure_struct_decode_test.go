// SPDX-License-Identifier: Apache-2.0

package mapstructure

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
)

// These tests pin down how decodeStructFromMap maps input keys onto struct fields, and how it tracks
// unused and unset keys, so that optimizations of that code path (eg. caching per-type field
// metadata, pooling buffers) can't silently change behavior.

type sdBasic struct {
	Tagged   string `mapstructure:"tagged_name"`
	Untagged int
	Both     bool `mapstructure:"both" json:"both_json" yaml:"both_yaml"`
	unexp    string
}

type SdEmbedded struct {
	EmbeddedField string `mapstructure:"embedded_field" yaml:"embedded_field" cfg:"embedded_field"`
	Shared        string `mapstructure:"shared" yaml:"shared" cfg:"shared"`
}

type sdSquashTag struct {
	SdEmbedded `mapstructure:",squash"`
	Outer      string `mapstructure:"outer"`
	Shared     string `mapstructure:"shared"`
}

type sdSquashPtr struct {
	*SdEmbedded `mapstructure:",squash"`
	Outer       string `mapstructure:"outer"`
}

type sdSquashUntagged struct {
	SdEmbedded
	Outer string `mapstructure:"outer"`
}

type sdUnexportedEmbedded struct {
	Value string `mapstructure:"value"`
}

type sdUnexportedEmbeddedOuter struct {
	sdUnexportedEmbedded
	Outer string `mapstructure:"outer"`
}

type sdSquashNonStruct struct {
	Bad   string `mapstructure:",squash"`
	Outer string `mapstructure:"outer"`
}

type sdSquashPtrNonStruct struct {
	Bad   *string `mapstructure:",squash"`
	Outer string  `mapstructure:"outer"`
}

type sdInline struct {
	SdEmbedded `yaml:",inline"`
	Outer      string `yaml:"outer"`
}

type sdRemain struct {
	Known string         `mapstructure:"known"`
	Rest  map[string]any `mapstructure:",remain"`
}

type sdRemainAny struct {
	Known string      `mapstructure:"known"`
	Rest  map[any]any `mapstructure:",remain"`
}

type sdRemainThenSquash struct {
	Known string         `mapstructure:"known"`
	Rest  map[string]any `mapstructure:",remain,squash"`
}

type sdSquashThenRemain struct {
	SdEmbedded `mapstructure:",squash,remain"`
	Known      string `mapstructure:"known"`
}

type sdDash struct {
	Dash  string `mapstructure:"-"`
	Other string `mapstructure:"other"`
}

type sdOmit struct {
	WithOpts string `mapstructure:"with_opts,omitempty"`
	OnlyOpts string `mapstructure:",omitempty"`
}

type sdDuplicateKey struct {
	A string `mapstructure:"same"`
	B string `mapstructure:"same"`
}

type sdNested struct {
	Name    string                `mapstructure:"name"`
	Child   sdBasic               `mapstructure:"child"`
	ChildP  *sdBasic              `mapstructure:"child_ptr"`
	ByKey   map[string]*sdBasic   `mapstructure:"by_key"`
	List    []sdBasic             `mapstructure:"list"`
	Deep    map[string]sdDeepNode `mapstructure:"deep"`
	Ignored string                `mapstructure:"ignored"`
}

type sdDeepNode struct {
	Value    int                   `mapstructure:"value"`
	Children map[string]sdDeepNode `mapstructure:"children"`
	Leaves   []*sdDeepNode         `mapstructure:"leaves"`
}

type sdMultiTag struct {
	YAMLOnly string `yaml:"yaml_only"`
	JSONOnly string `json:"json_only"`
	Both     string `yaml:"both_yaml" json:"both_json"`
	None     string
}

type sdPreset struct {
	A string         `mapstructure:"a"`
	B string         `mapstructure:"b"`
	M map[string]int `mapstructure:"m"`
}

// sdWide has more than 16 fields, to exercise both the small and large input paths when deriving
// unused keys.
type sdWide struct {
	F00 int `mapstructure:"f00"`
	F01 int `mapstructure:"f01"`
	F02 int `mapstructure:"f02"`
	F03 int `mapstructure:"f03"`
	F04 int `mapstructure:"f04"`
	F05 int `mapstructure:"f05"`
	F06 int `mapstructure:"f06"`
	F07 int `mapstructure:"f07"`
	F08 int `mapstructure:"f08"`
	F09 int `mapstructure:"f09"`
	F10 int `mapstructure:"f10"`
	F11 int `mapstructure:"f11"`
	F12 int `mapstructure:"f12"`
	F13 int `mapstructure:"f13"`
	F14 int `mapstructure:"f14"`
	F15 int `mapstructure:"f15"`
	F16 int `mapstructure:"f16"`
	F17 int `mapstructure:"f17"`
	F18 int `mapstructure:"f18"`
	F19 int `mapstructure:"f19"`

	Rest map[string]any `mapstructure:",remain"`
}

// wideInput returns an input setting the first n fields of sdWide plus the given extra keys.
func wideInput(n int, extra ...string) map[string]any {
	m := map[string]any{}
	for i := range n {
		m[fmt.Sprintf("f%02d", i)] = i + 1
	}
	for _, k := range extra {
		m[k] = "x-" + k
	}
	return m
}

// wideExpected returns the sdWide expected after decoding wideInput(n, extra...).
func wideExpected(n int, extra ...string) sdWide {
	var w sdWide
	v := reflect.ValueOf(&w).Elem()
	for i := range n {
		v.Field(i).SetInt(int64(i + 1))
	}
	if len(extra) > 0 {
		w.Rest = map[string]any{}
		for _, k := range extra {
			w.Rest[k] = "x-" + k
		}
	}
	return w
}

// remainMetadataKeys returns the Metadata.Keys reported when moving n unused keys to a remain field:
// decoding the remain map reports two formatted reflect.Values per key.
func remainMetadataKeys(n int) []string {
	keys := make([]string, 0, 2*n)
	for range 2 * n {
		keys = append(keys, "[<interface {} Value>]")
	}
	return keys
}

func wideKeys(n int) []string {
	keys := make([]string, 0, n)
	for i := range n {
		keys = append(keys, fmt.Sprintf("f%02d", i))
	}
	return keys
}

func wideUnset(n int) []string {
	keys := make([]string, 0, 20-n)
	for i := n; i < 20; i++ {
		keys = append(keys, fmt.Sprintf("f%02d", i))
	}
	return keys
}

func TestDecodeStructFromMap_Behavior(t *testing.T) {
	type testCase struct {
		config func(*DecoderConfig)
		input  any
		// target is a pointer to the value to decode into, possibly pre-populated.
		target any
		// expected is the expected value pointed by target after decoding.
		expected any
		// expectedErr lists substrings that must all be in the error. No error is expected if empty.
		expectedErr []string
		// expectedMetadata is checked if set. Unused and Unset are compared regardless of order.
		expectedMetadata *Metadata
		// noMetadata disables Metadata tracking.
		noMetadata bool
	}

	tests := map[string]testCase{
		"tagged, untagged and unexported fields": {
			input:    map[string]any{"tagged_name": "t", "untagged": 3, "both": true, "unexp": "ignored"},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "t", Untagged: 3, Both: true},
			expectedMetadata: &Metadata{
				Keys:   []string{"tagged_name", "Untagged", "both"},
				Unused: []string{"unexp"},
				Unset:  []string{},
			},
		},
		"field names are matched case-insensitively by default": {
			input:    map[string]any{"TAGGED_NAME": "t", "UnTaGgEd": 3, "Both": true},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "t", Untagged: 3, Both: true},
			expectedMetadata: &Metadata{
				Keys:   []string{"tagged_name", "Untagged", "both"},
				Unused: []string{},
				Unset:  []string{"unexp"},
			},
		},
		"exact key match takes precedence over case-insensitive match": {
			input:    map[string]any{"TAGGED_NAME": "upper", "tagged_name": "exact"},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "exact"},
			expectedMetadata: &Metadata{
				Keys:   []string{"tagged_name"},
				Unused: []string{"TAGGED_NAME"},
				// Unexported fields are reported as unset.
				Unset: []string{"Untagged", "both", "unexp"},
			},
		},
		"custom MatchName": {
			config: func(c *DecoderConfig) {
				c.MatchName = func(mapKey, fieldName string) bool { return mapKey == "x_"+fieldName }
			},
			input:    map[string]any{"x_tagged_name": "t", "TAGGED_NAME": "nope", "x_Untagged": 4},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "t", Untagged: 4},
			expectedMetadata: &Metadata{
				Keys:   []string{"tagged_name", "Untagged"},
				Unused: []string{"TAGGED_NAME"},
				Unset:  []string{"both", "unexp"},
			},
		},
		"custom MapFieldName only applies to untagged fields": {
			config: func(c *DecoderConfig) {
				c.MapFieldName = func(s string) string { return "mapped_" + strings.ToLower(s) }
			},
			input:    map[string]any{"tagged_name": "t", "mapped_untagged": 5, "Untagged": 6},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "t", Untagged: 5},
			expectedMetadata: &Metadata{
				Keys:   []string{"tagged_name", "mapped_untagged"},
				Unused: []string{"Untagged"},
				Unset:  []string{"both", "mapped_unexp"},
			},
		},
		"IgnoreUntaggedFields": {
			config:   func(c *DecoderConfig) { c.IgnoreUntaggedFields = true },
			input:    map[string]any{"tagged_name": "t", "untagged": 3},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "t"},
			expectedMetadata: &Metadata{
				Keys:   []string{"tagged_name"},
				Unused: []string{"untagged"},
				Unset:  []string{"both"},
			},
		},
		"dash tag is a regular key when decoding from a map": {
			input:    map[string]any{"-": "dash", "Dash": "field name", "other": "o"},
			target:   &sdDash{},
			expected: sdDash{Dash: "dash", Other: "o"},
			expectedMetadata: &Metadata{
				Keys:   []string{"-", "other"},
				Unused: []string{"Dash"},
				Unset:  []string{},
			},
		},
		"tag options without a name fall back to the field name": {
			input:    map[string]any{"with_opts": "w", "onlyopts": "o"},
			target:   &sdOmit{},
			expected: sdOmit{WithOpts: "w", OnlyOpts: "o"},
		},
		"several fields with the same key are all set": {
			input:    map[string]any{"same": "v"},
			target:   &sdDuplicateKey{},
			expected: sdDuplicateKey{A: "v", B: "v"},
			expectedMetadata: &Metadata{
				Keys:   []string{"same", "same"},
				Unused: []string{},
				Unset:  []string{},
			},
		},
		"squash tag": {
			input:    map[string]any{"embedded_field": "e", "outer": "o", "shared": "s"},
			target:   &sdSquashTag{},
			expected: sdSquashTag{SdEmbedded: SdEmbedded{EmbeddedField: "e", Shared: "s"}, Outer: "o", Shared: "s"},
			expectedMetadata: &Metadata{
				Keys:   []string{"outer", "shared", "embedded_field", "shared"},
				Unused: []string{},
				Unset:  []string{},
			},
		},
		"squash tag on embedded pointer": {
			input:    map[string]any{"embedded_field": "e", "outer": "o"},
			target:   &sdSquashPtr{SdEmbedded: &SdEmbedded{Shared: "preset"}},
			expected: sdSquashPtr{SdEmbedded: &SdEmbedded{EmbeddedField: "e", Shared: "preset"}, Outer: "o"},
		},
		"squash tag on nil embedded pointer allocates it": {
			input:    map[string]any{"embedded_field": "e", "outer": "o"},
			target:   &sdSquashPtr{},
			expected: sdSquashPtr{SdEmbedded: &SdEmbedded{EmbeddedField: "e"}, Outer: "o"},
		},
		"untagged embedded struct without Squash is a nested field": {
			input:    map[string]any{"SdEmbedded": map[string]any{"embedded_field": "e"}, "embedded_field": "top", "outer": "o"},
			target:   &sdSquashUntagged{},
			expected: sdSquashUntagged{SdEmbedded: SdEmbedded{EmbeddedField: "e"}, Outer: "o"},
			expectedMetadata: &Metadata{
				Keys:   []string{"SdEmbedded.embedded_field", "SdEmbedded", "outer"},
				Unused: []string{"embedded_field"},
				Unset:  []string{"SdEmbedded.shared"},
			},
		},
		"untagged embedded struct of an unexported type without Squash is an unexported field": {
			input:    map[string]any{"sdUnexportedEmbedded": map[string]any{"value": "e"}, "value": "top", "outer": "o"},
			target:   &sdUnexportedEmbeddedOuter{},
			expected: sdUnexportedEmbeddedOuter{Outer: "o"},
			expectedMetadata: &Metadata{
				Keys:   []string{"outer"},
				Unused: []string{"sdUnexportedEmbedded", "value"},
				Unset:  []string{},
			},
		},
		"untagged embedded struct of an unexported type with Squash": {
			config:   func(c *DecoderConfig) { c.Squash = true },
			input:    map[string]any{"value": "v", "outer": "o"},
			target:   &sdUnexportedEmbeddedOuter{},
			expected: sdUnexportedEmbeddedOuter{sdUnexportedEmbedded: sdUnexportedEmbedded{Value: "v"}, Outer: "o"},
		},
		"untagged embedded struct with Squash": {
			config:   func(c *DecoderConfig) { c.Squash = true },
			input:    map[string]any{"embedded_field": "e", "outer": "o"},
			target:   &sdSquashUntagged{},
			expected: sdSquashUntagged{SdEmbedded: SdEmbedded{EmbeddedField: "e"}, Outer: "o"},
			expectedMetadata: &Metadata{
				Keys:   []string{"outer", "embedded_field"},
				Unused: []string{},
				Unset:  []string{"shared"},
			},
		},
		"squash tag on a non-struct field": {
			input:       map[string]any{"outer": "o", "bad": "b"},
			target:      &sdSquashNonStruct{},
			expected:    sdSquashNonStruct{Outer: "o"},
			expectedErr: []string{"Bad", "unsupported type for squash: string"},
		},
		"squash tag on a pointer to a non-struct": {
			input:       map[string]any{"outer": "o"},
			target:      &sdSquashPtrNonStruct{Bad: new("b")},
			expected:    sdSquashPtrNonStruct{Bad: new("b"), Outer: "o"},
			expectedErr: []string{"Bad", "unsupported type for squashed pointer: string"},
		},
		"custom TagName and SquashTagOption": {
			config:   func(c *DecoderConfig) { c.TagName = "yaml"; c.SquashTagOption = "inline" },
			input:    map[string]any{"embedded_field": "e", "outer": "o"},
			target:   &sdInline{},
			expected: sdInline{SdEmbedded: SdEmbedded{EmbeddedField: "e"}, Outer: "o"},
		},
		"custom SquashTagOption doesn't match the default option": {
			config:   func(c *DecoderConfig) { c.SquashTagOption = "inline" },
			input:    map[string]any{"embedded_field": "top", "SdEmbedded": map[string]any{"embedded_field": "e"}, "outer": "o"},
			target:   &sdSquashTag{},
			expected: sdSquashTag{SdEmbedded: SdEmbedded{EmbeddedField: "e"}, Outer: "o"},
		},
		"multiple tag names": {
			config: func(c *DecoderConfig) { c.TagName = "yaml,json" },
			input: map[string]any{
				"yaml_only": "y", "json_only": "j", "both_yaml": "by", "both_json": "bj", "none": "n",
			},
			target:   &sdMultiTag{},
			expected: sdMultiTag{YAMLOnly: "y", JSONOnly: "j", Both: "by", None: "n"},
			expectedMetadata: &Metadata{
				Keys:   []string{"yaml_only", "json_only", "both_yaml", "None"},
				Unused: []string{"both_json"},
				Unset:  []string{},
			},
		},
		"remain collects unused keys": {
			input:    map[string]any{"known": "k", "a": 1, "b": "two"},
			target:   &sdRemain{},
			expected: sdRemain{Known: "k", Rest: map[string]any{"a": 1, "b": "two"}},
			expectedMetadata: &Metadata{
				Keys:   append([]string{"known"}, remainMetadataKeys(2)...),
				Unused: []string{},
				Unset:  []string{},
			},
		},
		"remain is left untouched without unused keys": {
			input:    map[string]any{"known": "k"},
			target:   &sdRemain{},
			expected: sdRemain{Known: "k"},
			expectedMetadata: &Metadata{
				Keys:   []string{"known"},
				Unused: []string{},
				Unset:  []string{},
			},
		},
		"remain with interface keys": {
			input:    map[any]any{"known": "k", 1: "one", "b": 2},
			target:   &sdRemainAny{},
			expected: sdRemainAny{Known: "k", Rest: map[any]any{1: "one", "b": 2}},
		},
		"remain and ErrorUnused": {
			config:   func(c *DecoderConfig) { c.ErrorUnused = true },
			input:    map[string]any{"known": "k", "a": 1},
			target:   &sdRemain{},
			expected: sdRemain{Known: "k", Rest: map[string]any{"a": 1}},
		},
		"remain before squash in the tag": {
			input:    map[string]any{"known": "k", "a": 1},
			target:   &sdRemainThenSquash{},
			expected: sdRemainThenSquash{Known: "k", Rest: map[string]any{"a": 1}},
		},
		"squash before remain in the tag": {
			input:    map[string]any{"known": "k", "embedded_field": "e", "a": 1},
			target:   &sdSquashThenRemain{},
			expected: sdSquashThenRemain{SdEmbedded: SdEmbedded{EmbeddedField: "e"}, Known: "k"},
			expectedMetadata: &Metadata{
				Keys:   []string{"known", "embedded_field"},
				Unused: []string{"a"},
				Unset:  []string{"shared"},
			},
		},
		"ErrorUnused lists sorted unused keys": {
			config:      func(c *DecoderConfig) { c.ErrorUnused = true },
			input:       map[string]any{"tagged_name": "t", "zzz": 1, "aaa": 2, "mmm": 3},
			target:      &sdBasic{},
			expected:    sdBasic{Tagged: "t"},
			expectedErr: []string{"has invalid keys: aaa, mmm, zzz"},
		},
		"ErrorUnused in nested struct": {
			config: func(c *DecoderConfig) { c.ErrorUnused = true },
			input: map[string]any{
				"name":  "n",
				"child": map[string]any{"tagged_name": "t", "bogus": 1},
			},
			target:      &sdNested{},
			expected:    sdNested{Name: "n", Child: sdBasic{Tagged: "t"}},
			expectedErr: []string{"'child' has invalid keys: bogus"},
		},
		"ErrorUnset lists unset fields": {
			config:      func(c *DecoderConfig) { c.ErrorUnset = true },
			input:       map[string]any{"tagged_name": "t"},
			target:      &sdBasic{},
			expected:    sdBasic{Tagged: "t"},
			expectedErr: []string{"has unset fields: Untagged, both"},
		},
		"ErrorUnused and ErrorUnset together": {
			config:      func(c *DecoderConfig) { c.ErrorUnused = true; c.ErrorUnset = true },
			input:       map[string]any{"tagged_name": "t", "extra": 1},
			target:      &sdBasic{},
			expected:    sdBasic{Tagged: "t"},
			expectedErr: []string{"has invalid keys: extra"},
		},
		"metadata of nested structs is prefixed": {
			input: map[string]any{
				"name":      "n",
				"child":     map[string]any{"tagged_name": "t", "bogus": 1},
				"child_ptr": map[string]any{"both": true},
				"top_bogus": 2,
			},
			target: &sdNested{},
			expected: sdNested{
				Name:   "n",
				Child:  sdBasic{Tagged: "t"},
				ChildP: &sdBasic{Both: true},
			},
			expectedMetadata: &Metadata{
				Keys:   []string{"name", "child.tagged_name", "child", "child_ptr.both", "child_ptr"},
				Unused: []string{"child.bogus", "top_bogus"},
				Unset: []string{
					"child.Untagged", "child.both", "child.unexp",
					"child_ptr.tagged_name", "child_ptr.Untagged", "child_ptr.unexp",
					"by_key", "list", "deep", "ignored",
				},
			},
		},
		"nested maps, slices and pointers of structs": {
			input: map[string]any{
				"by_key": map[string]any{
					"a": map[string]any{"tagged_name": "ta"},
					"b": map[string]any{"untagged": 2},
				},
				"list": []any{
					map[string]any{"tagged_name": "l0"},
					map[string]any{"both": true},
				},
				"deep": map[string]any{
					"root": map[string]any{
						"value": 1,
						"children": map[string]any{
							"c1": map[string]any{
								"value":    2,
								"children": map[string]any{"c2": map[string]any{"value": 3}},
								"leaves":   []any{map[string]any{"value": 4}, map[string]any{"value": 5}},
							},
						},
					},
				},
			},
			target: &sdNested{},
			expected: sdNested{
				ByKey: map[string]*sdBasic{"a": {Tagged: "ta"}, "b": {Untagged: 2}},
				List:  []sdBasic{{Tagged: "l0"}, {Both: true}},
				Deep: map[string]sdDeepNode{
					"root": {
						Value: 1,
						Children: map[string]sdDeepNode{
							"c1": {
								Value:    2,
								Children: map[string]sdDeepNode{"c2": {Value: 3}},
								Leaves:   []*sdDeepNode{{Value: 4}, {Value: 5}},
							},
						},
					},
				},
			},
		},
		"map with interface keys": {
			input:    map[any]any{"tagged_name": "t", "Untagged": 3},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "t", Untagged: 3},
		},
		"map with interface keys holding non-string values": {
			// Tracking unused keys in Metadata or ErrorUnused requires string keys.
			noMetadata: true,
			input:      map[any]any{"tagged_name": "t", 42: "ignored"},
			target:     &sdBasic{},
			expected:   sdBasic{Tagged: "t"},
		},
		"map with non-string keys": {
			input:       map[int]any{1: "t"},
			target:      &sdBasic{},
			expected:    sdBasic{},
			expectedErr: []string{"needs a map with string keys"},
		},
		"struct to struct": {
			input:    sdBasic{Tagged: "t", Untagged: 3, Both: true, unexp: "dropped"},
			target:   &struct{ sdBasic }{},
			expected: struct{ sdBasic }{},
		},
		"struct to different struct": {
			input: struct {
				Tagged   string `mapstructure:"tagged_name"`
				Untagged int
			}{Tagged: "t", Untagged: 3},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "t", Untagged: 3},
		},
		"existing values are kept when ZeroFields is false": {
			input:    map[string]any{"a": "new", "m": map[string]any{"y": 2}},
			target:   &sdPreset{A: "old", B: "kept", M: map[string]int{"x": 1}},
			expected: sdPreset{A: "new", B: "kept", M: map[string]int{"x": 1, "y": 2}},
		},
		"ZeroFields replaces maps": {
			config:   func(c *DecoderConfig) { c.ZeroFields = true },
			input:    map[string]any{"a": "new", "m": map[string]any{"y": 2}},
			target:   &sdPreset{A: "old", B: "kept", M: map[string]int{"x": 1}},
			expected: sdPreset{A: "new", B: "kept", M: map[string]int{"y": 2}},
		},
		"decode error in a field doesn't stop other fields": {
			input:       map[string]any{"a": []int{1}, "b": "ok"},
			target:      &sdPreset{},
			expected:    sdPreset{B: "ok"},
			expectedErr: []string{"'a' expected type 'string'"},
		},
		"DecodeHook sees field values": {
			config: func(c *DecoderConfig) {
				c.DecodeHook = func(from, to reflect.Type, data any) (any, error) {
					if s, ok := data.(string); ok && to.Kind() == reflect.String {
						return strings.ToUpper(s), nil
					}
					return data, nil
				}
			},
			input:    map[string]any{"a": "x", "b": "y"},
			target:   &sdPreset{},
			expected: sdPreset{A: "X", B: "Y"},
		},
		"WeaklyTypedInput": {
			config:   func(c *DecoderConfig) { c.WeaklyTypedInput = true },
			input:    map[string]any{"tagged_name": 12, "untagged": "34", "both": "1"},
			target:   &sdBasic{},
			expected: sdBasic{Tagged: "12", Untagged: 34, Both: true},
		},
	}

	// Inputs on both sides of the threshold where unused keys are derived with a set rather than
	// linear scans.
	for _, n := range []int{0, 1, 15, 16, 17, 20} {
		for _, extra := range [][]string{nil, {"extra1"}, {"extra1", "extra2", "extra3"}} {
			name := fmt.Sprintf("wide struct with %d fields set and %d extra keys", n, len(extra))
			tests[name] = testCase{
				input:    wideInput(n, extra...),
				target:   &sdWide{},
				expected: wideExpected(n, extra...),
				expectedMetadata: &Metadata{
					Keys:   append(wideKeys(n), remainMetadataKeys(len(extra))...),
					Unused: []string{},
					Unset:  wideUnset(n),
				},
			}

			if len(extra) > 0 {
				invalidKeys := append(wideKeys(n), extra...)
				sort.Strings(invalidKeys)
				tests[name+" and ErrorUnused without remain"] = testCase{
					config:      func(c *DecoderConfig) { c.ErrorUnused = true },
					input:       wideInput(n, extra...),
					target:      &struct{ sdBasic }{},
					expected:    struct{ sdBasic }{},
					expectedErr: []string{"has invalid keys: " + strings.Join(invalidKeys, ", ")},
				}
			}
		}
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var md Metadata
			cfg := &DecoderConfig{Result: tc.target}
			if !tc.noMetadata {
				cfg.Metadata = &md
			}
			if tc.config != nil {
				tc.config(cfg)
			}
			dec, err := NewDecoder(cfg)
			if err != nil {
				t.Fatalf("NewDecoder() error: %v", err)
			}

			err = dec.Decode(tc.input)
			if len(tc.expectedErr) == 0 {
				if err != nil {
					t.Fatalf("Decode() unexpected error: %v", err)
				}
			} else {
				if err == nil {
					t.Fatalf("Decode() expected error containing %q, got nil", tc.expectedErr)
				}
				for _, s := range tc.expectedErr {
					if !strings.Contains(err.Error(), s) {
						t.Errorf("Decode() error %q doesn't contain %q", err.Error(), s)
					}
				}
			}

			if got := reflect.ValueOf(tc.target).Elem().Interface(); !reflect.DeepEqual(got, tc.expected) {
				t.Errorf("decoded value mismatch\n got: %#v\nwant: %#v", got, tc.expected)
			}

			if tc.expectedMetadata != nil {
				assertMetadata(t, *tc.expectedMetadata, md)
			}
		})
	}
}

func assertMetadata(t *testing.T, expected, actual Metadata) {
	t.Helper()
	norm := func(s []string, sorted bool) []string {
		s = append([]string{}, s...)
		if sorted {
			sort.Strings(s)
		}
		return s
	}
	if got, want := norm(actual.Keys, false), norm(expected.Keys, false); !reflect.DeepEqual(got, want) {
		t.Errorf("Metadata.Keys mismatch\n got: %q\nwant: %q", got, want)
	}
	if got, want := norm(actual.Unused, true), norm(expected.Unused, true); !reflect.DeepEqual(got, want) {
		t.Errorf("Metadata.Unused mismatch\n got: %q\nwant: %q", got, want)
	}
	if got, want := norm(actual.Unset, true), norm(expected.Unset, true); !reflect.DeepEqual(got, want) {
		t.Errorf("Metadata.Unset mismatch\n got: %q\nwant: %q", got, want)
	}
}

// sdConfigSensitive decodes differently depending on the TagName, SquashTagOption,
// IgnoreUntaggedFields and MapFieldName options.
type sdConfigSensitive struct {
	SdEmbedded `yaml:",inline" cfg:",squash"`

	A string `mapstructure:"a_ms" yaml:"a_yaml" cfg:"a_cfg"`
	B string `yaml:"b_yaml"`
	C string
}

var sdConfigSensitiveInput = map[string]any{
	"a_ms": "a_ms", "a_yaml": "a_yaml", "a_cfg": "a_cfg",
	"b_yaml": "b_yaml", "B": "B",
	"C": "C", "field_C": "field_C",
	"embedded_field": "embedded_field",
	"SdEmbedded":     map[string]any{"embedded_field": "nested"},
}

var sdConfigSensitiveCases = []struct {
	name     string
	config   func(*DecoderConfig)
	expected sdConfigSensitive
}{
	{
		name:     "default",
		expected: sdConfigSensitive{SdEmbedded: SdEmbedded{EmbeddedField: "nested"}, A: "a_ms", B: "B", C: "C"},
	},
	{
		name:     "yaml",
		config:   func(c *DecoderConfig) { c.TagName = "yaml" },
		expected: sdConfigSensitive{SdEmbedded: SdEmbedded{EmbeddedField: "nested"}, A: "a_yaml", B: "b_yaml", C: "C"},
	},
	{
		name:     "yaml with inline",
		config:   func(c *DecoderConfig) { c.TagName = "yaml"; c.SquashTagOption = "inline" },
		expected: sdConfigSensitive{SdEmbedded: SdEmbedded{EmbeddedField: "embedded_field"}, A: "a_yaml", B: "b_yaml", C: "C"},
	},
	{
		name:     "cfg",
		config:   func(c *DecoderConfig) { c.TagName = "cfg" },
		expected: sdConfigSensitive{SdEmbedded: SdEmbedded{EmbeddedField: "embedded_field"}, A: "a_cfg", B: "B", C: "C"},
	},
	{
		name:     "cfg with inline",
		config:   func(c *DecoderConfig) { c.TagName = "cfg"; c.SquashTagOption = "inline" },
		expected: sdConfigSensitive{SdEmbedded: SdEmbedded{EmbeddedField: "nested"}, A: "a_cfg", B: "B", C: "C"},
	},
	{
		name:     "cfg then yaml tags",
		config:   func(c *DecoderConfig) { c.TagName = "cfg,yaml" },
		expected: sdConfigSensitive{SdEmbedded: SdEmbedded{EmbeddedField: "embedded_field"}, A: "a_cfg", B: "b_yaml", C: "C"},
	},
	{
		name:     "yaml ignoring untagged fields",
		config:   func(c *DecoderConfig) { c.TagName = "yaml"; c.IgnoreUntaggedFields = true },
		expected: sdConfigSensitive{SdEmbedded: SdEmbedded{EmbeddedField: "nested"}, A: "a_yaml", B: "b_yaml"},
	},
	{
		name:     "default ignoring untagged fields",
		config:   func(c *DecoderConfig) { c.IgnoreUntaggedFields = true },
		expected: sdConfigSensitive{A: "a_ms"},
	},
	{
		name: "custom MapFieldName",
		config: func(c *DecoderConfig) {
			c.MapFieldName = func(s string) string { return "field_" + s }
		},
		expected: sdConfigSensitive{A: "a_ms", C: "field_C"},
	},
}

func decodeConfigSensitive(t testing.TB, config func(*DecoderConfig)) (sdConfigSensitive, error) {
	var out sdConfigSensitive
	cfg := &DecoderConfig{Result: &out}
	if config != nil {
		config(cfg)
	}
	dec, err := NewDecoder(cfg)
	if err != nil {
		t.Fatalf("NewDecoder() error: %v", err)
	}
	return out, dec.Decode(sdConfigSensitiveInput)
}

// Decoding the same type with different decoder configs must not leak state between them.
func TestDecodeStructFromMap_SameTypeDifferentConfigs(t *testing.T) {
	// Run the cases twice, in both orders, so that each config runs both first and after the others.
	for _, order := range []string{"forward", "backward"} {
		for i := range sdConfigSensitiveCases {
			tc := sdConfigSensitiveCases[i]
			if order == "backward" {
				tc = sdConfigSensitiveCases[len(sdConfigSensitiveCases)-1-i]
			}
			t.Run(order+"/"+tc.name, func(t *testing.T) {
				for range 2 {
					got, err := decodeConfigSensitive(t, tc.config)
					if err != nil {
						t.Fatalf("Decode() error: %v", err)
					}
					if !reflect.DeepEqual(got, tc.expected) {
						t.Errorf("decoded value mismatch\n got: %#v\nwant: %#v", got, tc.expected)
					}
				}
			})
		}
	}
}

func TestDecodeStructFromMap_ConcurrentDifferentConfigs(t *testing.T) {
	const goroutines = 8
	const iterations = 50

	var wg sync.WaitGroup
	errs := make(chan error, goroutines*len(sdConfigSensitiveCases))
	for g := range goroutines {
		for i := range sdConfigSensitiveCases {
			tc := sdConfigSensitiveCases[(i+g)%len(sdConfigSensitiveCases)]
			wg.Go(func() {
				for range iterations {
					got, err := decodeConfigSensitive(t, tc.config)
					if err != nil {
						errs <- fmt.Errorf("%s: Decode() error: %w", tc.name, err)
						return
					}
					if !reflect.DeepEqual(got, tc.expected) {
						errs <- fmt.Errorf("%s: decoded value mismatch\n got: %#v\nwant: %#v", tc.name, got, tc.expected)
						return
					}
				}
			})
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// A DecodeHook decoding a nested struct while the outer struct is being decoded must not corrupt
// the outer decoding.
func TestDecodeStructFromMap_ReentrantDecodeFromHook(t *testing.T) {
	type inner struct {
		X string `mapstructure:"x"`
		Y string `mapstructure:"y"`
	}
	type outer struct {
		A     string `mapstructure:"a"`
		Inner string `mapstructure:"inner"`
		B     string `mapstructure:"b"`
		C     inner  `mapstructure:"c"`
		D     string `mapstructure:"d"`
	}

	hook := func(from, to reflect.Type, data any) (any, error) {
		m, ok := data.(map[string]any)
		if !ok || to.Kind() != reflect.String {
			return data, nil
		}
		// Decode the map into a struct with a nested decoder, and flatten it into a string.
		var in inner
		if err := Decode(m, &in); err != nil {
			return nil, err
		}
		return in.X + "+" + in.Y, nil
	}

	var out outer
	dec, err := NewDecoder(&DecoderConfig{Result: &out, DecodeHook: hook})
	if err != nil {
		t.Fatal(err)
	}
	err = dec.Decode(map[string]any{
		"a":     "a",
		"inner": map[string]any{"x": "1", "y": "2"},
		"b":     "b",
		"c":     map[string]any{"x": "3", "y": "4"},
		"d":     "d",
	})
	if err != nil {
		t.Fatalf("Decode() error: %v", err)
	}
	expected := outer{A: "a", Inner: "1+2", B: "b", C: inner{X: "3", Y: "4"}, D: "d"}
	if !reflect.DeepEqual(out, expected) {
		t.Errorf("decoded value mismatch\n got: %#v\nwant: %#v", out, expected)
	}
}

// Decoding after a failed decoding of the same type must not be affected by it.
func TestDecodeStructFromMap_AfterError(t *testing.T) {
	for range 3 {
		var bad sdNested
		err := Decode(map[string]any{
			"name":   "n",
			"child":  map[string]any{"untagged": []string{"not an int"}},
			"by_key": map[string]any{"a": map[string]any{"both": []string{"not a bool"}}},
		}, &bad)
		if err == nil {
			t.Fatal("Decode() expected an error")
		}

		var good sdNested
		if err := Decode(map[string]any{
			"name":  "ok",
			"child": map[string]any{"tagged_name": "t"},
			"list":  []any{map[string]any{"untagged": 1}},
		}, &good); err != nil {
			t.Fatalf("Decode() error: %v", err)
		}
		expected := sdNested{Name: "ok", Child: sdBasic{Tagged: "t"}, List: []sdBasic{{Untagged: 1}}}
		if !reflect.DeepEqual(good, expected) {
			t.Errorf("decoded value mismatch\n got: %#v\nwant: %#v", good, expected)
		}
	}
}

// Large maps of structs, like per-tenant limits, must decode every entry independently.
func TestDecodeStructFromMap_ManyEntries(t *testing.T) {
	const entries = 500

	input := map[string]any{}
	expected := map[string]*sdWide{}
	for i := range entries {
		key := fmt.Sprintf("tenant-%d", i)
		n := i % 21
		var extra []string
		if i%3 == 0 {
			extra = []string{fmt.Sprintf("unknown_%d", i)}
		}
		input[key] = wideInput(n, extra...)
		w := wideExpected(n, extra...)
		expected[key] = &w
	}

	var out map[string]*sdWide
	if err := Decode(input, &out); err != nil {
		t.Fatalf("Decode() error: %v", err)
	}
	if !reflect.DeepEqual(out, expected) {
		for k, want := range expected {
			if got := out[k]; !reflect.DeepEqual(got, want) {
				t.Errorf("%s: decoded value mismatch\n got: %#v\nwant: %#v", k, got, want)
			}
		}
		t.Errorf("got %d entries, want %d", len(out), len(expected))
	}
}
