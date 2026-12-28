# Brief: Encode Explicit Null Values in Table Rows

## Problem

Table users who define a nullable column with a default value cannot store `null` in that column. Today [`encode_row`](crates/baserunna-storage/src/table/schema.rs) omits every `Datum::Null`. When a reader calls [`load_row`](crates/baserunna-storage/src/table/mod.rs) or [`decode_stored_row`](crates/baserunna-storage/src/table/mod.rs), [`fill_defaults`](crates/baserunna-storage/src/table/mod.rs) treats the absent column as missing and substitutes the column default.

This causes wrong reads and silent index corruption. If the column has a unique index, a row inserted with `null` indexes `null`, reads back the default value, and then deletes the index entry for the default value during a later update. That delete can remove another row's entry and let duplicate values enter the unique index.

## Necessity

If we do nothing, any nullable column with a default corrupts data and unique indexes. Because `nullable` defaults to `true` in the table API, a user triggers this bug by declaring a column with a `default` and omitting `"nullable": false`.

## Request

The user asked to fix this `TODO.md` blocker by encoding `Datum::Null` in the row format directly. That fixes the root cause in `encode_row` and `decode_row`.

## Precedent

Standard row-oriented databases separate an explicit `null` from a column added after the row was written. SQLite and PostgreSQL distinguish stored `NULL` values from columns missing from older row records (`attmissingval` in PostgreSQL).

## Design Choice

We considered four options:

1. **Do nothing.** Leaves silent data and unique-index corruption in place. Rejected.
2. **Forbid nullable columns with defaults.** Rejects valid schemas and breaks the shorthand `{"name": "v", "type": "string", "default": "x"}` because `nullable` defaults to `true`. Rejected.
3. **Store `D_NULL` only for columns with defaults, or store `next_column_id` per row.** Selective `D_NULL` fails if a future `alter_column` adds a default to an existing column without splitting backfill defaults. A per-row `next_column_id` watermark couples decoding to monotonic column IDs and full-row writes.
4. **Encode `D_NULL` (`0`) for every `Datum::Null` in `encode_row` and decode it in `decode_row`.** This makes `encode_row` and `decode_row` lossless and self-describing without schema context. Each stored `null` adds 2 raw bytes for column IDs 0..127 (under 1 byte after zstd block compression in segments) and leaves decode CPU nearly unchanged because `fill_defaults` already inserts `Datum::Null` into `Row` for missing columns. `EventSchema::row` does not insert `Datum::Null`, so unsealed event rows are unaffected.

We choose option 4 for simplicity and future compatibility.

## Cost

- **New concepts:** None for users.
- **New options:** None.
- **New failure modes:** Older binaries cannot decode rows containing the new `D_NULL` tag, which matches Baserunna's existing stop-all-nodes upgrade rule in `DEPLOYING.md`. Wide sparse tables with many `null` columns add 2 uncompressed bytes per `null` column in the manifest tail before zstd segment compression.
- **Weaker guarantees:** None.
- **Code to maintain:** About 10 lines in `schema.rs`, plus tests.

## Size

About 10 lines of production code in `crates/baserunna-storage/src/table/schema.rs` and about 80 lines of tests in `crates/baserunna-storage/src/table/tests.rs`.

## Verdict

Build it.
