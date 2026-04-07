package cron

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type fieldSpec struct {
	name   string
	min    int
	max    int
	allow7 bool
	values []bool
	any    bool
}

// Expression 表示已解析的六段秒级 cron 表达式。
type Expression struct {
	raw      string
	location *time.Location
	seconds  fieldSpec
	minutes  fieldSpec
	hours    fieldSpec
	dom      fieldSpec
	months   fieldSpec
	dow      fieldSpec
}

// ParseExpression 解析六段秒级 cron 表达式。
func ParseExpression(raw string, location *time.Location) (Expression, error) {
	if location == nil {
		location = time.Local
	}
	parts := strings.Fields(strings.TrimSpace(raw))
	if len(parts) != 6 {
		return Expression{}, fmt.Errorf("%w: expected 6 fields, got %d", ErrInvalidExpression, len(parts))
	}

	expr := Expression{raw: raw, location: location}
	var err error
	if expr.seconds, err = parseField("seconds", parts[0], 0, 59, false); err != nil {
		return Expression{}, err
	}
	if expr.minutes, err = parseField("minutes", parts[1], 0, 59, false); err != nil {
		return Expression{}, err
	}
	if expr.hours, err = parseField("hours", parts[2], 0, 23, false); err != nil {
		return Expression{}, err
	}
	if expr.dom, err = parseField("day-of-month", parts[3], 1, 31, false); err != nil {
		return Expression{}, err
	}
	if expr.months, err = parseField("month", parts[4], 1, 12, false); err != nil {
		return Expression{}, err
	}
	if expr.dow, err = parseField("day-of-week", parts[5], 0, 6, true); err != nil {
		return Expression{}, err
	}

	return expr, nil
}

// MustParseExpression 用于测试或初始化阶段快速解析表达式。
func MustParseExpression(raw string, location *time.Location) Expression {
	expr, err := ParseExpression(raw, location)
	if err != nil {
		panic(err)
	}
	return expr
}

// Raw 返回原始表达式。
func (e Expression) Raw() string {
	return e.raw
}

// Location 返回表达式使用的时区。
func (e Expression) Location() *time.Location {
	return e.location
}

// Next 返回给定时间之后的下一次触发时间。
func (e Expression) Next(after time.Time) (time.Time, error) {
	current := after.In(e.location).Truncate(time.Second).Add(time.Second)
	deadline := current.AddDate(5, 0, 0)
	for !current.After(deadline) {
		if e.matches(current) {
			return current, nil
		}
		current = current.Add(time.Second)
	}
	return time.Time{}, fmt.Errorf("%w: no matching time found", ErrInvalidExpression)
}

func (e Expression) matches(t time.Time) bool {
	if !e.seconds.match(t.Second()) || !e.minutes.match(t.Minute()) || !e.hours.match(t.Hour()) {
		return false
	}
	if !e.months.match(int(t.Month())) {
		return false
	}

	domMatch := e.dom.match(t.Day())
	dowValue := int(t.Weekday())
	dowMatch := e.dow.match(dowValue)
	if e.dow.allow7 && dowValue == 0 && e.dow.values[7] {
		dowMatch = true
	}

	if e.dom.any && e.dow.any {
		return true
	}
	if e.dom.any {
		return dowMatch
	}
	if e.dow.any {
		return domMatch
	}
	return domMatch || dowMatch
}

func parseField(name, raw string, min, max int, allow7 bool) (fieldSpec, error) {
	field := fieldSpec{
		name:   name,
		min:    min,
		max:    max,
		allow7: allow7,
		values: make([]bool, max+2),
	}
	if raw == "*" {
		field.any = true
		for i := min; i <= max; i++ {
			field.values[i] = true
		}
		if allow7 {
			field.values[7] = true
		}
		return field, nil
	}

	segments := strings.Split(raw, ",")
	for _, segment := range segments {
		segment = strings.TrimSpace(segment)
		if segment == "" {
			return fieldSpec{}, fmt.Errorf("%w: empty token in %s", ErrInvalidExpression, name)
		}
		if err := applySegment(&field, segment); err != nil {
			return fieldSpec{}, err
		}
	}

	return field, nil
}

func applySegment(field *fieldSpec, segment string) error {
	base := segment
	step := 1
	if strings.Contains(segment, "/") {
		parts := strings.Split(segment, "/")
		if len(parts) != 2 {
			return fmt.Errorf("%w: invalid step syntax %q in %s", ErrInvalidExpression, segment, field.name)
		}
		base = parts[0]
		parsedStep, err := strconv.Atoi(parts[1])
		if err != nil || parsedStep <= 0 {
			return fmt.Errorf("%w: invalid step %q in %s", ErrInvalidExpression, parts[1], field.name)
		}
		step = parsedStep
	}

	start, end, err := parseRange(field, base)
	if err != nil {
		return err
	}
	for value := start; value <= end; value += step {
		field.values[value] = true
	}
	return nil
}

func parseRange(field *fieldSpec, raw string) (int, int, error) {
	if raw == "" || raw == "*" {
		return field.min, field.max, nil
	}
	if strings.Contains(raw, "-") {
		parts := strings.Split(raw, "-")
		if len(parts) != 2 {
			return 0, 0, fmt.Errorf("%w: invalid range %q in %s", ErrInvalidExpression, raw, field.name)
		}
		start, err := parseNumber(field, parts[0])
		if err != nil {
			return 0, 0, err
		}
		end, err := parseNumber(field, parts[1])
		if err != nil {
			return 0, 0, err
		}
		if start > end {
			return 0, 0, fmt.Errorf("%w: invalid descending range %q in %s", ErrInvalidExpression, raw, field.name)
		}
		return start, end, nil
	}
	value, err := parseNumber(field, raw)
	if err != nil {
		return 0, 0, err
	}
	return value, value, nil
}

func parseNumber(field *fieldSpec, raw string) (int, error) {
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid number %q in %s", ErrInvalidExpression, raw, field.name)
	}
	if field.allow7 && value == 7 {
		return value, nil
	}
	if value < field.min || value > field.max {
		return 0, fmt.Errorf("%w: value %d out of range for %s", ErrInvalidExpression, value, field.name)
	}
	return value, nil
}

func (f fieldSpec) match(value int) bool {
	if value < 0 || value >= len(f.values) {
		return false
	}
	return f.values[value]
}
