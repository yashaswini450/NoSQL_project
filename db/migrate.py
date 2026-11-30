"""Show or apply PostgreSQL schema migrations.

python -m db.migrate            # apply pending migrations, then show status
python -m db.migrate --status   # only show which migrations are applied

Migrations are additive (no existing run is deleted). The loader and reporter also
apply pending migrations automatically before they touch the database.
"""
import argparse

from db.postgres_loader import DEFAULT_PG_DSN, RelationalResultLoader


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pg-dsn", default=DEFAULT_PG_DSN, help="PostgreSQL DSN (or set POSTGRES_DSN)")
    parser.add_argument("--status", action="store_true", help="show status without applying anything")
    args = parser.parse_args()
    loader = RelationalResultLoader(pg_dsn=args.pg_dsn)
    try:
        if not args.status:
            applied = loader._apply_migrations()
            print(f"Applied {len(applied)} migration(s): {applied}" if applied else "Schema is up to date")
        for item in loader.migration_status():
            state = item["applied_at"].isoformat(timespec="seconds") if item["applied_at"] else "PENDING"
            print(f"  {item['version']:03d}  {item['name']:<16} {item['file']:<34} {state}")
    finally:
        loader.close()


if __name__ == "__main__":
    main()
