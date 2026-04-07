package cron

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseExpressionAcceptsSupportedOperators(t *testing.T) {
	t.Parallel()

	_, err := ParseExpression("*/5 0,15 9-18/3 * 1,6,12 1-5", time.UTC)
	require.NoError(t, err)
}

func TestParseExpressionRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	_, err := ParseExpression("* * * * *", time.UTC)
	require.ErrorIs(t, err, ErrInvalidExpression)

	_, err = ParseExpression("61 * * * * *", time.UTC)
	require.ErrorIs(t, err, ErrInvalidExpression)

	_, err = ParseExpression("*/0 * * * * *", time.UTC)
	require.ErrorIs(t, err, ErrInvalidExpression)
}

func TestExpressionNextRespectsSecondsAndTimezone(t *testing.T) {
	t.Parallel()

	location := time.FixedZone("UTC+8", 8*3600)
	expr := MustParseExpression("*/10 * * * * *", location)
	start := time.Date(2026, 3, 26, 10, 0, 5, 0, location)
	next, err := expr.Next(start)
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 3, 26, 10, 0, 10, 0, location), next)
}

func TestExpressionNextUsesLinuxStyleDomDowSemantics(t *testing.T) {
	t.Parallel()

	expr := MustParseExpression("0 0 9 1 * 1", time.UTC)
	start := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	next, err := expr.Next(start)
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 3, 9, 9, 0, 0, 0, time.UTC), next)
}
