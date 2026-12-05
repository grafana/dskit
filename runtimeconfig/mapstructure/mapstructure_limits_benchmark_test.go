// SPDX-License-Identifier: Apache-2.0

package mapstructure

import (
	"fmt"
	"testing"
	"time"
)

// benchLimits mimics a large per-tenant limits struct (like Mimir's validation.Limits):
// many yaml-tagged fields with long struct tags, part of them in a squashed embedded struct.
type benchLimits struct {
	benchLimitsEmbedded

	Field000 int            `yaml:"field_000" json:"field_000" category:"advanced" doc:"Some long documentation string for field 0, as found in real-world configs."`
	Field001 float64        `yaml:"field_001" json:"field_001" category:"advanced" doc:"Some long documentation string for field 1, as found in real-world configs."`
	Field002 string         `yaml:"field_002" json:"field_002" category:"advanced" doc:"Some long documentation string for field 2, as found in real-world configs."`
	Field003 bool           `yaml:"field_003" json:"field_003" category:"advanced" doc:"Some long documentation string for field 3, as found in real-world configs."`
	Field004 time.Duration  `yaml:"field_004" json:"field_004" category:"advanced" doc:"Some long documentation string for field 4, as found in real-world configs."`
	Field005 []string       `yaml:"field_005" json:"field_005" category:"advanced" doc:"Some long documentation string for field 5, as found in real-world configs."`
	Field006 map[string]int `yaml:"field_006" json:"field_006" category:"advanced" doc:"Some long documentation string for field 6, as found in real-world configs."`
	Field007 int64          `yaml:"field_007" json:"field_007" category:"advanced" doc:"Some long documentation string for field 7, as found in real-world configs."`
	Field008 int            `yaml:"field_008" json:"field_008" category:"advanced" doc:"Some long documentation string for field 8, as found in real-world configs."`
	Field009 float64        `yaml:"field_009" json:"field_009" category:"advanced" doc:"Some long documentation string for field 9, as found in real-world configs."`
	Field010 string         `yaml:"field_010" json:"field_010" category:"advanced" doc:"Some long documentation string for field 10, as found in real-world configs."`
	Field011 bool           `yaml:"field_011" json:"field_011" category:"advanced" doc:"Some long documentation string for field 11, as found in real-world configs."`
	Field012 time.Duration  `yaml:"field_012" json:"field_012" category:"advanced" doc:"Some long documentation string for field 12, as found in real-world configs."`
	Field013 []string       `yaml:"field_013" json:"field_013" category:"advanced" doc:"Some long documentation string for field 13, as found in real-world configs."`
	Field014 map[string]int `yaml:"field_014" json:"field_014" category:"advanced" doc:"Some long documentation string for field 14, as found in real-world configs."`
	Field015 int64          `yaml:"field_015" json:"field_015" category:"advanced" doc:"Some long documentation string for field 15, as found in real-world configs."`
	Field016 int            `yaml:"field_016" json:"field_016" category:"advanced" doc:"Some long documentation string for field 16, as found in real-world configs."`
	Field017 float64        `yaml:"field_017" json:"field_017" category:"advanced" doc:"Some long documentation string for field 17, as found in real-world configs."`
	Field018 string         `yaml:"field_018" json:"field_018" category:"advanced" doc:"Some long documentation string for field 18, as found in real-world configs."`
	Field019 bool           `yaml:"field_019" json:"field_019" category:"advanced" doc:"Some long documentation string for field 19, as found in real-world configs."`
	Field020 time.Duration  `yaml:"field_020" json:"field_020" category:"advanced" doc:"Some long documentation string for field 20, as found in real-world configs."`
	Field021 []string       `yaml:"field_021" json:"field_021" category:"advanced" doc:"Some long documentation string for field 21, as found in real-world configs."`
	Field022 map[string]int `yaml:"field_022" json:"field_022" category:"advanced" doc:"Some long documentation string for field 22, as found in real-world configs."`
	Field023 int64          `yaml:"field_023" json:"field_023" category:"advanced" doc:"Some long documentation string for field 23, as found in real-world configs."`
	Field024 int            `yaml:"field_024" json:"field_024" category:"advanced" doc:"Some long documentation string for field 24, as found in real-world configs."`
	Field025 float64        `yaml:"field_025" json:"field_025" category:"advanced" doc:"Some long documentation string for field 25, as found in real-world configs."`
	Field026 string         `yaml:"field_026" json:"field_026" category:"advanced" doc:"Some long documentation string for field 26, as found in real-world configs."`
	Field027 bool           `yaml:"field_027" json:"field_027" category:"advanced" doc:"Some long documentation string for field 27, as found in real-world configs."`
	Field028 time.Duration  `yaml:"field_028" json:"field_028" category:"advanced" doc:"Some long documentation string for field 28, as found in real-world configs."`
	Field029 []string       `yaml:"field_029" json:"field_029" category:"advanced" doc:"Some long documentation string for field 29, as found in real-world configs."`
	Field030 map[string]int `yaml:"field_030" json:"field_030" category:"advanced" doc:"Some long documentation string for field 30, as found in real-world configs."`
	Field031 int64          `yaml:"field_031" json:"field_031" category:"advanced" doc:"Some long documentation string for field 31, as found in real-world configs."`
	Field032 int            `yaml:"field_032" json:"field_032" category:"advanced" doc:"Some long documentation string for field 32, as found in real-world configs."`
	Field033 float64        `yaml:"field_033" json:"field_033" category:"advanced" doc:"Some long documentation string for field 33, as found in real-world configs."`
	Field034 string         `yaml:"field_034" json:"field_034" category:"advanced" doc:"Some long documentation string for field 34, as found in real-world configs."`
	Field035 bool           `yaml:"field_035" json:"field_035" category:"advanced" doc:"Some long documentation string for field 35, as found in real-world configs."`
	Field036 time.Duration  `yaml:"field_036" json:"field_036" category:"advanced" doc:"Some long documentation string for field 36, as found in real-world configs."`
	Field037 []string       `yaml:"field_037" json:"field_037" category:"advanced" doc:"Some long documentation string for field 37, as found in real-world configs."`
	Field038 map[string]int `yaml:"field_038" json:"field_038" category:"advanced" doc:"Some long documentation string for field 38, as found in real-world configs."`
	Field039 int64          `yaml:"field_039" json:"field_039" category:"advanced" doc:"Some long documentation string for field 39, as found in real-world configs."`
	Field040 int            `yaml:"field_040" json:"field_040" category:"advanced" doc:"Some long documentation string for field 40, as found in real-world configs."`
	Field041 float64        `yaml:"field_041" json:"field_041" category:"advanced" doc:"Some long documentation string for field 41, as found in real-world configs."`
	Field042 string         `yaml:"field_042" json:"field_042" category:"advanced" doc:"Some long documentation string for field 42, as found in real-world configs."`
	Field043 bool           `yaml:"field_043" json:"field_043" category:"advanced" doc:"Some long documentation string for field 43, as found in real-world configs."`
	Field044 time.Duration  `yaml:"field_044" json:"field_044" category:"advanced" doc:"Some long documentation string for field 44, as found in real-world configs."`
	Field045 []string       `yaml:"field_045" json:"field_045" category:"advanced" doc:"Some long documentation string for field 45, as found in real-world configs."`
	Field046 map[string]int `yaml:"field_046" json:"field_046" category:"advanced" doc:"Some long documentation string for field 46, as found in real-world configs."`
	Field047 int64          `yaml:"field_047" json:"field_047" category:"advanced" doc:"Some long documentation string for field 47, as found in real-world configs."`
	Field048 int            `yaml:"field_048" json:"field_048" category:"advanced" doc:"Some long documentation string for field 48, as found in real-world configs."`
	Field049 float64        `yaml:"field_049" json:"field_049" category:"advanced" doc:"Some long documentation string for field 49, as found in real-world configs."`
	Field050 string         `yaml:"field_050" json:"field_050" category:"advanced" doc:"Some long documentation string for field 50, as found in real-world configs."`
	Field051 bool           `yaml:"field_051" json:"field_051" category:"advanced" doc:"Some long documentation string for field 51, as found in real-world configs."`
	Field052 time.Duration  `yaml:"field_052" json:"field_052" category:"advanced" doc:"Some long documentation string for field 52, as found in real-world configs."`
	Field053 []string       `yaml:"field_053" json:"field_053" category:"advanced" doc:"Some long documentation string for field 53, as found in real-world configs."`
	Field054 map[string]int `yaml:"field_054" json:"field_054" category:"advanced" doc:"Some long documentation string for field 54, as found in real-world configs."`
	Field055 int64          `yaml:"field_055" json:"field_055" category:"advanced" doc:"Some long documentation string for field 55, as found in real-world configs."`
	Field056 int            `yaml:"field_056" json:"field_056" category:"advanced" doc:"Some long documentation string for field 56, as found in real-world configs."`
	Field057 float64        `yaml:"field_057" json:"field_057" category:"advanced" doc:"Some long documentation string for field 57, as found in real-world configs."`
	Field058 string         `yaml:"field_058" json:"field_058" category:"advanced" doc:"Some long documentation string for field 58, as found in real-world configs."`
	Field059 bool           `yaml:"field_059" json:"field_059" category:"advanced" doc:"Some long documentation string for field 59, as found in real-world configs."`
	Field060 time.Duration  `yaml:"field_060" json:"field_060" category:"advanced" doc:"Some long documentation string for field 60, as found in real-world configs."`
	Field061 []string       `yaml:"field_061" json:"field_061" category:"advanced" doc:"Some long documentation string for field 61, as found in real-world configs."`
	Field062 map[string]int `yaml:"field_062" json:"field_062" category:"advanced" doc:"Some long documentation string for field 62, as found in real-world configs."`
	Field063 int64          `yaml:"field_063" json:"field_063" category:"advanced" doc:"Some long documentation string for field 63, as found in real-world configs."`
	Field064 int            `yaml:"field_064" json:"field_064" category:"advanced" doc:"Some long documentation string for field 64, as found in real-world configs."`
	Field065 float64        `yaml:"field_065" json:"field_065" category:"advanced" doc:"Some long documentation string for field 65, as found in real-world configs."`
	Field066 string         `yaml:"field_066" json:"field_066" category:"advanced" doc:"Some long documentation string for field 66, as found in real-world configs."`
	Field067 bool           `yaml:"field_067" json:"field_067" category:"advanced" doc:"Some long documentation string for field 67, as found in real-world configs."`
	Field068 time.Duration  `yaml:"field_068" json:"field_068" category:"advanced" doc:"Some long documentation string for field 68, as found in real-world configs."`
	Field069 []string       `yaml:"field_069" json:"field_069" category:"advanced" doc:"Some long documentation string for field 69, as found in real-world configs."`
	Field070 map[string]int `yaml:"field_070" json:"field_070" category:"advanced" doc:"Some long documentation string for field 70, as found in real-world configs."`
	Field071 int64          `yaml:"field_071" json:"field_071" category:"advanced" doc:"Some long documentation string for field 71, as found in real-world configs."`
	Field072 int            `yaml:"field_072" json:"field_072" category:"advanced" doc:"Some long documentation string for field 72, as found in real-world configs."`
	Field073 float64        `yaml:"field_073" json:"field_073" category:"advanced" doc:"Some long documentation string for field 73, as found in real-world configs."`
	Field074 string         `yaml:"field_074" json:"field_074" category:"advanced" doc:"Some long documentation string for field 74, as found in real-world configs."`
	Field075 bool           `yaml:"field_075" json:"field_075" category:"advanced" doc:"Some long documentation string for field 75, as found in real-world configs."`
	Field076 time.Duration  `yaml:"field_076" json:"field_076" category:"advanced" doc:"Some long documentation string for field 76, as found in real-world configs."`
	Field077 []string       `yaml:"field_077" json:"field_077" category:"advanced" doc:"Some long documentation string for field 77, as found in real-world configs."`
	Field078 map[string]int `yaml:"field_078" json:"field_078" category:"advanced" doc:"Some long documentation string for field 78, as found in real-world configs."`
	Field079 int64          `yaml:"field_079" json:"field_079" category:"advanced" doc:"Some long documentation string for field 79, as found in real-world configs."`
}

type benchLimitsEmbedded struct {
	Field080 int            `yaml:"field_080" json:"field_080" category:"advanced" doc:"Some long documentation string for field 80, as found in real-world configs."`
	Field081 float64        `yaml:"field_081" json:"field_081" category:"advanced" doc:"Some long documentation string for field 81, as found in real-world configs."`
	Field082 string         `yaml:"field_082" json:"field_082" category:"advanced" doc:"Some long documentation string for field 82, as found in real-world configs."`
	Field083 bool           `yaml:"field_083" json:"field_083" category:"advanced" doc:"Some long documentation string for field 83, as found in real-world configs."`
	Field084 time.Duration  `yaml:"field_084" json:"field_084" category:"advanced" doc:"Some long documentation string for field 84, as found in real-world configs."`
	Field085 []string       `yaml:"field_085" json:"field_085" category:"advanced" doc:"Some long documentation string for field 85, as found in real-world configs."`
	Field086 map[string]int `yaml:"field_086" json:"field_086" category:"advanced" doc:"Some long documentation string for field 86, as found in real-world configs."`
	Field087 int64          `yaml:"field_087" json:"field_087" category:"advanced" doc:"Some long documentation string for field 87, as found in real-world configs."`
	Field088 int            `yaml:"field_088" json:"field_088" category:"advanced" doc:"Some long documentation string for field 88, as found in real-world configs."`
	Field089 float64        `yaml:"field_089" json:"field_089" category:"advanced" doc:"Some long documentation string for field 89, as found in real-world configs."`
	Field090 string         `yaml:"field_090" json:"field_090" category:"advanced" doc:"Some long documentation string for field 90, as found in real-world configs."`
	Field091 bool           `yaml:"field_091" json:"field_091" category:"advanced" doc:"Some long documentation string for field 91, as found in real-world configs."`
	Field092 time.Duration  `yaml:"field_092" json:"field_092" category:"advanced" doc:"Some long documentation string for field 92, as found in real-world configs."`
	Field093 []string       `yaml:"field_093" json:"field_093" category:"advanced" doc:"Some long documentation string for field 93, as found in real-world configs."`
	Field094 map[string]int `yaml:"field_094" json:"field_094" category:"advanced" doc:"Some long documentation string for field 94, as found in real-world configs."`
	Field095 int64          `yaml:"field_095" json:"field_095" category:"advanced" doc:"Some long documentation string for field 95, as found in real-world configs."`
	Field096 int            `yaml:"field_096" json:"field_096" category:"advanced" doc:"Some long documentation string for field 96, as found in real-world configs."`
	Field097 float64        `yaml:"field_097" json:"field_097" category:"advanced" doc:"Some long documentation string for field 97, as found in real-world configs."`
	Field098 string         `yaml:"field_098" json:"field_098" category:"advanced" doc:"Some long documentation string for field 98, as found in real-world configs."`
	Field099 bool           `yaml:"field_099" json:"field_099" category:"advanced" doc:"Some long documentation string for field 99, as found in real-world configs."`
}

func benchTenantLimitsInput(tenants, overridesPerTenant int) map[string]any {
	values := []any{42, 1.5, "value", true, "1m", []any{"a", "b"}, map[string]any{"k": 1}, 7}
	input := make(map[string]any, tenants)
	for t := 0; t < tenants; t++ {
		overrides := make(map[string]any, overridesPerTenant)
		for o := 0; o < overridesPerTenant; o++ {
			f := (t*7 + o*13) % 100
			overrides[fmt.Sprintf("field_%03d", f)] = values[f%len(values)]
		}
		input[fmt.Sprintf("tenant-%d", t)] = overrides
	}
	return input
}

func Benchmark_DecodeTenantLimits(b *testing.B) {
	for _, tenants := range []int{100, 2000} {
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			input := benchTenantLimitsInput(tenants, 5)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var out map[string]*benchLimits
				dec, err := NewDecoder(&DecoderConfig{
					DecodeHook:  StringToTimeDurationHookFunc(),
					Result:      &out,
					TagName:     "yaml",
					Squash:      true,
					ErrorUnused: true,
					ZeroFields:  true,
					ErrorNil:    true,
					MatchName:   func(mapKey, fieldName string) bool { return mapKey == fieldName },
				})
				if err != nil {
					b.Fatal(err)
				}
				if err := dec.Decode(input); err != nil {
					b.Fatal(err)
				}
				if len(out) != tenants {
					b.Fatalf("unexpected number of tenants: %d", len(out))
				}
			}
		})
	}
}
