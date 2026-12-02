/**
 * SPDX-FileComment: Schema Guard Tests
 * SPDX-FileType: SOURCE
 * SPDX-FileContributor: ZHENG Robert
 * SPDX-FileCopyrightText: 2026 ZHENG Robert
 * SPDX-License-Identifier: Apache-2.0
 *
 * @file schemaguard_test.go
 * @brief Unit tests for mode parsing, version resolution and record validation
 * @version 0.24.0
 * @date 2026-12-02
 *
 * @author ZHENG Robert (robert@hase-zheng.net)
 * @copyright Copyright (c) 2026 ZHENG Robert
 * @LICENSE Apache-2.0
 */

package schemaguard

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseMode(t *testing.T) {
	for in, want := range map[string]Mode{"": Off, "off": Off, "warn": Warn, "enforce": Enforce} {
		got, err := ParseMode(in)
		if err != nil || got != want {
			t.Errorf("ParseMode(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"on", "WARN", "true", " enforce"} {
		if _, err := ParseMode(in); err == nil {
			t.Errorf("ParseMode(%q) must fail", in)
		}
	}
}

func TestNewRejectsEmptyFieldList(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("expected error for empty field list")
	}
}

func TestHighestVersionPerFieldApplies(t *testing.T) {
	s, err := New([]Field{
		{Name: "A", Required: true, Version: 1},
		{Name: "A", Required: false, Version: 3},
		{Name: "B", Required: true, Version: 1}, // exists only in a lower version: kept
	})
	if err != nil {
		t.Fatal(err)
	}
	got := s.Validate(map[string]any{})
	want := []Violation{{Field: "B", Rule: RuleMissing}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v (A v3 is not required)", got, want)
	}
	if sum := s.Summary(); sum != "2 fields (1 required, versions: 1, 3)" {
		t.Errorf("unexpected summary %q", sum)
	}
}

func TestValidateRules(t *testing.T) {
	s, _ := New([]Field{
		{Name: "Department.Code", Required: true, Version: 1},
		{Name: "LastName", Required: true, Version: 1},
		{Name: "UDF1", Required: false, Version: 1},
	})

	cases := []struct {
		name   string
		record any
		want   []Violation
	}{
		{"valid", map[string]any{"Department.Code": "AB-C-345", "LastName": "Doe", "UDF1": ""}, nil},
		{"not object", []any{"x"}, []Violation{{Rule: RuleNotObject}}},
		{"scalar", "x", []Violation{{Rule: RuleNotObject}}},
		{"empty and nil", map[string]any{"Department.Code": "", "LastName": nil}, []Violation{
			{Field: "Department.Code", Rule: RuleEmpty}, {Field: "LastName", Rule: RuleEmpty}}},
		{"keys match 1:1", map[string]any{"department.code": "AB-C-345", "LastName": "Doe"}, []Violation{
			{Field: "Department.Code", Rule: RuleMissing}, {Field: "department.code", Rule: RuleUnknownField}}},
		{"misspelled key", map[string]any{"Department.Code": "X", "LastName": "Doe", "deprtment.code": "AB-C-345"}, []Violation{
			{Field: "deprtment.code", Rule: RuleUnknownField}}},
	}
	for _, c := range cases {
		if got := s.Validate(c.record); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestValidateIsReadOnlyAndHidesValues(t *testing.T) {
	s, _ := New([]Field{{Name: "SSNValue", Required: true, Version: 1}})
	record := map[string]any{"SSNValue": "secret-123", "Inactive": "secret-456"}
	before := map[string]any{"SSNValue": "secret-123", "Inactive": "secret-456"}

	vs := s.Validate(record)
	if !reflect.DeepEqual(record, before) {
		t.Errorf("record was modified: %v", record)
	}
	msg := Format(vs)
	if msg != `unknown_field "Inactive"` || strings.Contains(msg, "secret") {
		t.Errorf("unexpected message %q", msg)
	}
}
