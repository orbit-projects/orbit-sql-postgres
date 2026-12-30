# Changelog

Notable changes to `orbit-sql-postgres` are recorded here.

## Unreleased

- Remove dependency-manifest inventories from the architecture guide.

- Remove workspace install commands and source-tree file listings from public documentation.
- Initial release notes for the async PostgreSQL adapter, including pooled SQL access, explicit
  transaction ownership, bounded shutdown, and provider error mapping.
- Documented optional read-only replica routing, TLS defaults, and the unknown outcome possible when
  cancellation or connection loss occurs during commit. Migrations and automatic failover remain
  outside the adapter contract.
