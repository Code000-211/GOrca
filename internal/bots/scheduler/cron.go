package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
)

// Clock provides time operations so tests can inject a deterministic fake clock.
type Clock interface {
	Now() time.Time
}

// RealClock delegates to the standard library clock.
type RealClock struct{}

// Now returns the current UTC time.
func (RealClock) Now() time.Time { return time.Now().UTC() }

// CronExpr is a compiled standard 5-field cron expression:
// minute (0-59), hour (0-23), day-of-month (1-31), month (1-12), day-of-week (0-6, 7==0).
type CronExpr struct {
	raw     string
	minutes [60]bool
	hours   [24]bool
	dom     [32]bool // 1..31
	months  [13]bool // 1..12
	dow     [7]bool  // 0=Sun..6=Sat
	domStar bool
	dowStar bool
}

// ParseCron parses a standard 5-field cron expression or a common @alias.
func ParseCron(expr string) (*CronExpr, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty expression", bots.ErrInvalidCron)
	}
	if expanded, ok := expandAlias(trimmed); ok {
		trimmed = expanded
	}
	fields := strings.Fields(trimmed)
	if len(fields) != 5 {
		return nil, fmt.Errorf("%w: expected 5 fields, got %d in %q", bots.ErrInvalidCron, len(fields), expr)
	}

	c := &CronExpr{
		raw:     expr,
		domStar: fields[2] == "*",
		dowStar: fields[4] == "*",
	}

	if err := parseField(fields[0], 0, 59, c.minutes[:], false); err != nil {
		return nil, fmt.Errorf("%w: minute field %q: %v", bots.ErrInvalidCron, fields[0], err)
	}
	if err := parseField(fields[1], 0, 23, c.hours[:], false); err != nil {
		return nil, fmt.Errorf("%w: hour field %q: %v", bots.ErrInvalidCron, fields[1], err)
	}
	if err := parseField(fields[2], 1, 31, c.dom[:], false); err != nil {
		return nil, fmt.Errorf("%w: day-of-month field %q: %v", bots.ErrInvalidCron, fields[2], err)
	}
	if err := parseField(fields[3], 1, 12, c.months[:], false); err != nil {
		return nil, fmt.Errorf("%w: month field %q: %v", bots.ErrInvalidCron, fields[3], err)
	}
	if err := parseField(fields[4], 0, 7, c.dow[:], true); err != nil {
		return nil, fmt.Errorf("%w: day-of-week field %q: %v", bots.ErrInvalidCron, fields[4], err)
	}
	return c, nil
}

func expandAlias(s string) (string, bool) {
	switch strings.ToLower(s) {
	case "@yearly", "@annually":
		return "0 0 1 1 *", true
	case "@monthly":
		return "0 0 1 * *", true
	case "@weekly":
		return "0 0 * * 0", true
	case "@daily", "@midnight":
		return "0 0 * * *", true
	case "@hourly":
		return "0 * * * *", true
	default:
		return "", false
	}
}

func parseField(field string, minVal, maxVal int, out []bool, wrapSunday bool) error {
	parts := strings.Split(field, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return fmt.Errorf("empty list element")
		}
		step := 1
		rangePart := part
		if idx := strings.IndexByte(part, '/'); idx >= 0 {
			rangePart = part[:idx]
			stepStr := part[idx+1:]
			v, err := strconv.Atoi(stepStr)
			if err != nil || v <= 0 {
				return fmt.Errorf("invalid step %q", stepStr)
			}
			step = v
		}

		var start, end int
		switch {
		case rangePart == "*":
			start = minVal
			end = maxVal
			if wrapSunday {
				end = 6
			}
		case strings.ContainsRune(rangePart, '-'):
			bounds := strings.SplitN(rangePart, "-", 2)
			s, err := strconv.Atoi(bounds[0])
			if err != nil {
				return fmt.Errorf("invalid range start %q", bounds[0])
			}
			e, err := strconv.Atoi(bounds[1])
			if err != nil {
				return fmt.Errorf("invalid range end %q", bounds[1])
			}
			if s < minVal || s > maxVal || e < minVal || e > maxVal {
				return fmt.Errorf("range %d-%d out of bounds [%d,%d]", s, e, minVal, maxVal)
			}
			if s > e {
				return fmt.Errorf("range start %d exceeds end %d", s, e)
			}
			start, end = s, e
		default:
			v, err := strconv.Atoi(rangePart)
			if err != nil {
				return fmt.Errorf("invalid value %q", rangePart)
			}
			if v < minVal || v > maxVal {
				return fmt.Errorf("value %d out of bounds [%d,%d]", v, minVal, maxVal)
			}
			start = v
			if strings.ContainsRune(part, '/') {
				end = maxVal
				if wrapSunday {
					end = 6
				}
			} else {
				end = v
			}
		}

		for v := start; v <= end; v += step {
			idx := v
			if wrapSunday && idx == 7 {
				idx = 0
			}
			if idx >= 0 && idx < len(out) {
				out[idx] = true
			}
		}
	}
	return nil
}

// String returns the original raw cron expression.
func (c *CronExpr) String() string {
	if c == nil {
		return ""
	}
	return c.raw
}

// NextFire returns the first time strictly after after that matches c in loc.
// If loc is nil, after's location is used.
func (c *CronExpr) NextFire(after time.Time, loc *time.Location) (time.Time, error) {
	if c == nil {
		return time.Time{}, fmt.Errorf("%w: nil cron expression", bots.ErrInvalidCron)
	}
	if loc == nil {
		loc = after.Location()
	}
	t := after.In(loc).Truncate(time.Minute).Add(time.Minute)
	limit := t.AddDate(5, 0, 0) // Guard against impossible schedules like Feb 31.

	for !t.After(limit) {
		if !c.months[int(t.Month())] {
			// Advance to the first minute of the next month.
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, loc)
			continue
		}
		if !c.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, loc)
			continue
		}
		if !c.hours[t.Hour()] {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, loc)
			continue
		}
		if !c.minutes[t.Minute()] {
			t = t.Add(time.Minute)
			continue
		}
		return t, nil
	}
	return time.Time{}, fmt.Errorf("%w: no matching time within 5 years for %q", bots.ErrInvalidCron, c.raw)
}

// Standard Vixie cron semantics: if both DOM and DOW are restricted (non-*),
// match if EITHER matches; otherwise match both.
func (c *CronExpr) dayMatches(t time.Time) bool {
	domMatch := c.dom[t.Day()]
	dowMatch := c.dow[int(t.Weekday())]
	if !c.domStar && !c.dowStar {
		return domMatch || dowMatch
	}
	return domMatch && dowMatch
}
