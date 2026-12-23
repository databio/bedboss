#!/usr/bin/env bash
# Create the limited database login of the nightly statistics job. Nathan runs
# this once, on his own computer:
#
#   bash production/rivanna/create_db_login.sh
#
# 1. Generates a password and stores it in pass (PASS_ENTRY below).
# 2. Creates the role bedbase_stats. It can read three tables and change only
#    the 18 statistics columns that `bedboss fill-stats` writes.
# 3. Logs in as the new role to check its rights.
# 4. Writes ~/.mobot-bedbase.env on Rivanna, readable only by its owner.
#
# Running it again is safe: it reuses the stored password and repeats steps 2 to
# 4. To change the password, delete the pass entry and run it again.
#
# The password is never printed and never a command's argument (`ps` shows those).
set -euo pipefail
set +x # `bash -x` would print the password

PASS_ENTRY=databio/bedbase/postgres_password_stats
HOST_ENTRY=databio/bedbase/postgres_host
# Sets PGPASSWORD for the postgres user (see ROLES.md in the same folder)
ADMIN_ENV="$HOME/Dropbox/workspaces/assistant/cloud-management/aws-main/rds/admin.env"

die() {
  echo "STOPPED: $1" >&2
  exit 1
}

# -X: no ~/.psqlrc. -w: never ask for a password. terse: an error never quotes the
# SQL, which holds the password.
run_psql() {
  psql "$1" -X -q -w -At -v ON_ERROR_STOP=1 -v VERBOSITY=terse --single-transaction -f -
}

echo "1/5 Checking that everything needed is reachable"
for command in pass psql ssh python3; do
  command -v "$command" >/dev/null || die "$command is not installed"
done
[[ -f "$ADMIN_ENV" ]] || die "$ADMIN_ENV does not exist"
db_host="$(pass show "$HOST_ENTRY")"
db_host="${db_host%%$'\n'*}"
[[ -n "$db_host" ]] || die "the pass entry $HOST_ENTRY is empty"
server="host=$db_host port=5432 dbname=bedbase sslmode=require"
set -a
# shellcheck source=/dev/null
source "$ADMIN_ENV"
set +a
[[ -n "${PGPASSWORD:-}" ]] || die "$ADMIN_ENV did not set PGPASSWORD"
run_psql "$server user=postgres" <<<"SELECT FROM bed_stats LIMIT 0;" ||
  die "can't log in to the database as postgres"
ssh riva true || die "can't reach Rivanna with 'ssh riva'"

echo "2/5 Password: $PASS_ENTRY in pass"
# Look for the file: `pass insert` overwrites without asking when it reads a pipe,
# and a failed `pass show` can also mean that the key is locked.
if [[ -f "${PASSWORD_STORE_DIR:-$HOME/.password-store}/$PASS_ENTRY.gpg" ]]; then
  echo "    already there, using it"
else
  new_password="$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')"
  printf '%s\n' "$new_password" | pass insert -e "$PASS_ENTRY" >/dev/null
  echo "    created"
fi
password="$(pass show "$PASS_ENTRY")"
password="${password%%$'\n'*}"
[[ "$password" =~ ^[A-Za-z0-9_-]{20,}$ ]] ||
  die "the password in $PASS_ENTRY must be 20 or more letters, digits, _ or -"

echo "3/5 Role bedbase_stats and its rights"
{
  cat <<'SQL'
SELECT 'CREATE ROLE bedbase_stats'
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bedbase_stats') \gexec
ALTER ROLE bedbase_stats LOGIN CONNECTION LIMIT 5;
GRANT CONNECT ON DATABASE bedbase TO bedbase_stats;
GRANT USAGE ON SCHEMA public TO bedbase_stats;
-- bbconf reads bed_metadata when it starts
GRANT SELECT ON bed, bed_metadata, bed_stats TO bedbase_stats;
GRANT UPDATE (number_of_regions, mean_region_width, gc_content, median_tss_dist, exon_frequency, exon_percentage,
  intron_frequency, intron_percentage, promoterprox_frequency, promoterprox_percentage,
  promotercore_frequency, promotercore_percentage, intergenic_frequency,
  intergenic_percentage, fiveutr_frequency, fiveutr_percentage, threeutr_frequency,
  threeutr_percentage, distributions) ON bed_stats TO bedbase_stats;
SQL
  printf "ALTER ROLE bedbase_stats PASSWORD '%s';\n" "$password"
} | run_psql "$server user=postgres"

echo "4/5 Logging in as bedbase_stats to check its rights"
# A GRANT that has no effect is only a warning, so ask the database
export PGPASSWORD="$password"
rights="$(
  run_psql "$server user=bedbase_stats" <<'SQL'
SELECT has_table_privilege('bed', 'SELECT')
  AND has_table_privilege('bed_metadata', 'SELECT')
  AND has_table_privilege('bed_stats', 'SELECT')
  AND (SELECT count(*) = 19 FROM pg_attribute
       WHERE attrelid = 'bed_stats'::regclass AND attnum > 0 AND NOT attisdropped
         AND has_column_privilege(attrelid, attnum, 'UPDATE'))
  AND NOT has_any_column_privilege('bed', 'INSERT, UPDATE')
  AND NOT has_any_column_privilege('bed_stats', 'INSERT')
  AND NOT has_table_privilege('bed', 'DELETE, TRUNCATE')
  AND NOT has_table_privilege('bed_stats', 'DELETE, TRUNCATE');
SELECT has_schema_privilege('public', 'CREATE');
SQL
)"
unset PGPASSWORD
[[ "${rights%%$'\n'*}" == t ]] || die "bedbase_stats does not have exactly the expected rights"
if [[ "${rights##*$'\n'}" == t ]]; then
  echo "    Note: every role can create tables in the bedbase database (an old Postgres"
  echo "    default). The nightly job never does, because its sessions start read-only."
fi

echo "5/5 ~/.mobot-bedbase.env on Rivanna"
# shellcheck disable=SC2016 # these variables belong to the shell on Rivanna
printf 'BEDBASE_STATS_DB_%s\n' "HOST=$db_host" "USER=bedbase_stats" "PASSWORD=$password" |
  ssh riva 'set -e
    umask 077
    file=~/.mobot-bedbase.env
    cat >"$file.new"
    [ "$(grep -c "^BEDBASE_STATS_DB_[A-Z]*=." "$file.new")" = 3 ]
    mv "$file.new" "$file"
    stat -c "    mode %a, %n" "$file"'

echo "Done. The nightly job can now log in to the database."
