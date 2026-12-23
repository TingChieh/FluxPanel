package database

import "fmt"

// TrafficMax caps counters below math.MaxInt64 so deltas never overflow into
// SQLite REAL and break int64 scans (#5762).
const TrafficMax = int64(9_000_000_000_000_000_000)

func ClampedAddExpr(col string) string {
	if IsPostgres() {
		return fmt.Sprintf("LEAST(CAST(%s AS NUMERIC) + CAST(? AS NUMERIC), %d)::bigint", col, TrafficMax)
	}
	return fmt.Sprintf("MIN(%s + ?, %d)", col, TrafficMax)
}

// SafeSumExpr adds two traffic counters without overflowing PostgreSQL BIGINT.
func SafeSumExpr(a, b string) string {
	if IsPostgres() {
		return fmt.Sprintf("(CAST(%s AS NUMERIC) + CAST(%s AS NUMERIC))", a, b)
	}
	return fmt.Sprintf("(%s + %s)", a, b)
}

// SafeDiffExpr subtracts two traffic values without overflowing PostgreSQL BIGINT.
func SafeDiffExpr(a, b string) string {
	if IsPostgres() {
		return fmt.Sprintf("(CAST(%s AS NUMERIC) - CAST(%s AS NUMERIC))", a, b)
	}
	return fmt.Sprintf("(%s - %s)", a, b)
}

func GreatestExpr(a, b string) string {
	if IsPostgres() {
		return fmt.Sprintf("GREATEST(%s::bigint, %s::bigint)", a, b)
	}
	return fmt.Sprintf("MAX(%s, %s)", a, b)
}

// ClientTrafficEnableMergeExpr: placeholders nodeEnable, now, deltaUp, deltaDown,
// nodeUp, nodeDown. Mirrors nodeDisableIsStale (#6228 / #4917 / #6870).
func ClientTrafficEnableMergeExpr() string {
	if IsPostgres() {
		return `CASE
		WHEN ?::boolean THEN enable::boolean
		WHEN (expiry_time <= 0 OR expiry_time > CAST(? AS BIGINT))
			AND (total <= 0 OR CAST(up AS NUMERIC) + CAST(? AS NUMERIC) + CAST(down AS NUMERIC) + CAST(? AS NUMERIC) < CAST(total AS NUMERIC))
			AND (total <= 0 OR CAST(? AS NUMERIC) + CAST(? AS NUMERIC) < CAST(total AS NUMERIC)) THEN enable::boolean
		ELSE false
	END`
	}
	return `CASE
		WHEN ? THEN enable
		WHEN (expiry_time <= 0 OR expiry_time > CAST(? AS BIGINT))
			AND (total <= 0 OR up + ? + down + ? < total)
			AND (total <= 0 OR CAST(? AS BIGINT) + CAST(? AS BIGINT) < total) THEN enable
		ELSE 0
	END`
}

// ClientTrafficExpiryMergeExpr keeps master absolute expiry; CAST avoids Postgres
// int4 inference on millisecond timestamps.
func ClientTrafficExpiryMergeExpr() string {
	return `CASE
		WHEN expiry_time > 0 THEN expiry_time
		ELSE CAST(? AS BIGINT)
	END`
}
