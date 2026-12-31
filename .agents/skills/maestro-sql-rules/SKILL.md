---
name: maestro-sql-rules
description: "Use when working on files matching **/*.go, **/*.sql. Applies sql schema and query standards for Remediation Orchestrator."
---

<!-- Generated file: .agents/skills/maestro-sql-rules/SKILL.md. Edit `.rules-source/` and run `bazel run //.rules-source:generate-rules`. -->

<!-- Source: .rules-source/maestro-sql-rules.md -->
<a id="sql-and-query-standards-for-maestro"></a>

# SQL and Query Standards for Remediation Orchestrator

## 1. Schema File Standards
- Use numbered migration files (e.g., `001_add_scripts_table.sql`)
- Always include both "create above / drop below" sections
- Use PostgreSQL-specific features:
```sql
-- Use gen_random_uuid() for primary keys
id uuid primary key default gen_random_uuid(),

-- Include timestamps for tracking
created_at timestamptz not null default now(),
updated_at timestamptz not null default now(),

-- Use appropriate PostgreSQL types
jsonb for JSON data
text for strings (not varchar)
timestamptz for timestamps
```


## 2. Table Naming and Structure
- Use snake_case for all identifiers
- Plural names for tables (e.g., `scripts`, `entrypoints`)
- Include standard columns:
```sql
create table table_name (
    id uuid primary key default gen_random_uuid(),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    -- ... table-specific columns ...
);
```


## 3. Go Database Interactions
- Always use pgx with NamedArgs for safety:
```go
rows, err := pool.Query(ctx,
    "select * from table where id = @id",
    pgx.NamedArgs{"id": someID})
```


- Use CollectRows for multiple results:
```go
items, err := pgx.CollectRows(rows,
    pgx.RowToStructByName[YourType])
```


- Use CollectExactlyOneRow for single results:
```go
item, err := pgx.CollectExactlyOneRow(rows,
    pgx.RowToStructByName[YourType])
```


## 4. Database Testing
- Use `dbtest.NewMaestroTestDB(t)` for PostgreSQL tests. It starts embedded PostgreSQL from Bazel-provided binaries, uses the cached migrated database template, and automatically cleans up the pool and database:
```go
pool := dbtest.NewMaestroTestDB(t)
```

- For migration tests, start with `dbtest.NewMaestroTestDBNoMigrate(t)`. Use `schematest.MigrateTo` to reach a specific version or `schema.Migrate` to apply all migrations.
- Use transactions for test isolation
- Implement proper table cleanup between tests

## 5. Error Handling
- Wrap database errors with context
- Handle `pgx.ErrNoRows` appropriately
- Use custom error types when needed
- Include proper error context in logs

## 6. Performance Considerations
- Use appropriate indexes
- Consider query performance
- Use prepared statements for repeated queries
- Include proper WHERE clauses
- Use EXPLAIN ANALYZE for query optimization

### Examples

❌ Bad: Incorrect table structure
```sql
create table items (
    id serial primary key,
    name varchar(255),
    created timestamp
);
```


✅ Good: Proper Remediation Orchestrator table structure
```sql
create table items (
    id uuid primary key default gen_random_uuid(),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    name text not null,
    metadata jsonb
);
```


❌ Bad: Unsafe query construction
```go
rows, err := pool.Query(ctx,
    "select * from items where id = " + id)
```


✅ Good: Safe query with NamedArgs
```go
rows, err := pool.Query(ctx,
    "select * from items where id = @id",
    pgx.NamedArgs{"id": id})
```
