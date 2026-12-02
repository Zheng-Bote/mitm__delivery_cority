/**
 * SPDX-FileComment: Schema Guard
 * SPDX-FileType: SOURCE
 * SPDX-FileContributor: ZHENG Robert
 * SPDX-FileCopyrightText: 2026 ZHENG Robert
 * SPDX-License-Identifier: Apache-2.0
 *
 * @file schemaguard.go
 * @brief Read-only validation of decoded records against a topic's target field definition
 * @version 0.24.0
 * @date 2026-12-02
 *
 * @author ZHENG Robert (robert@hase-zheng.net)
 * @copyright Copyright (c) 2026 ZHENG Robert
 * @LICENSE Apache-2.0
 */

// Package schemaguard validates decoded JSON records against target field definitions.
// It never modifies a record and never puts field values into its results.
package schemaguard

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Mode controls whether and how records are validated.
type Mode string

const (
	Off     Mode = "off"     // no validation
	Warn    Mode = "warn"    // log violations, send all records
	Enforce Mode = "enforce" // withhold records with violations
)

// ParseMode parses the json_guard job argument; an empty value means Off.
func ParseMode(s string) (Mode, error) {
	switch Mode(s) {
	case "", Off:
		return Off, nil
	case Warn, Enforce:
		return Mode(s), nil
	}
	return "", fmt.Errorf("invalid json_guard %q (allowed: off, warn, enforce)", s)
}

// Violation rules.
const (
	RuleNotObject    = "not_object"
	RuleMissing      = "missing"
	RuleEmpty        = "empty"
	RuleUnknownField = "unknown_field"
)

// Field is one row of the target field definition.
type Field struct {
	Name     string
	Required bool
	Version  int
}

// Violation names the offending field and the violated rule; it never carries a value.
type Violation struct {
	Field string
	Rule  string
}

func (v Violation) String() string {
	if v.Field == "" {
		return v.Rule
	}
	return fmt.Sprintf("%s %q", v.Rule, v.Field)
}

// Format joins violations for log and DLQ messages.
func Format(vs []Violation) string {
	parts := make([]string, len(vs))
	for i, v := range vs {
		parts[i] = v.String()
	}
	return strings.Join(parts, "; ")
}

// Schema is the effective field definition of a topic.
type Schema struct {
	fields map[string]Field
}

// New builds a schema; for each field name only the row with the highest version applies.
// Names are kept verbatim (keys must match 1:1). An empty field list is an error.
func New(fields []Field) (*Schema, error) {
	if len(fields) == 0 {
		return nil, errors.New("no target fields defined")
	}
	m := make(map[string]Field, len(fields))
	for _, f := range fields {
		if cur, ok := m[f.Name]; !ok || f.Version > cur.Version {
			m[f.Name] = f
		}
	}
	return &Schema{fields: m}, nil
}

// Validate checks a decoded record without modifying it. Violations are sorted by field and rule.
func (s *Schema) Validate(record any) []Violation {
	m, ok := record.(map[string]any)
	if !ok {
		return []Violation{{Rule: RuleNotObject}}
	}
	var vs []Violation
	for key := range m {
		if _, defined := s.fields[key]; !defined {
			vs = append(vs, Violation{Field: key, Rule: RuleUnknownField})
		}
	}
	for name, f := range s.fields {
		if !f.Required {
			continue
		}
		v, present := m[name]
		switch {
		case !present:
			vs = append(vs, Violation{Field: name, Rule: RuleMissing})
		case v == nil || v == "":
			vs = append(vs, Violation{Field: name, Rule: RuleEmpty})
		}
	}
	sort.Slice(vs, func(i, j int) bool {
		if vs[i].Field != vs[j].Field {
			return vs[i].Field < vs[j].Field
		}
		return vs[i].Rule < vs[j].Rule
	})
	return vs
}

// Summary describes the schema for the start audit line, e.g. "21 fields (3 required, versions: 1, 3)".
func (s *Schema) Summary() string {
	required := 0
	seen := map[int]bool{}
	var versions []int
	for _, f := range s.fields {
		if f.Required {
			required++
		}
		if !seen[f.Version] {
			seen[f.Version] = true
			versions = append(versions, f.Version)
		}
	}
	sort.Ints(versions)
	vs := make([]string, len(versions))
	for i, v := range versions {
		vs[i] = fmt.Sprint(v)
	}
	return fmt.Sprintf("%d fields (%d required, versions: %s)", len(s.fields), required, strings.Join(vs, ", "))
}
