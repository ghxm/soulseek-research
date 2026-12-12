#!/bin/bash
# Cloud-init script to set up database server + client on the same machine

# Install Docker and docker-compose
curl -fsSL https://get.docker.com -o get-docker.sh
sh get-docker.sh
systemctl enable docker
systemctl start docker

# Install docker-compose
curl -L "https://github.com/docker/compose/releases/download/v2.24.0/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
chmod +x /usr/local/bin/docker-compose
ln -sf /usr/local/bin/docker-compose /usr/bin/docker-compose

# Create archive directory on local storage
mkdir -p /opt/archives
chmod 755 /opt/archives

# Clone repo first to use existing files
cd /opt
git clone https://github.com/ghxm/soulseek-research.git
cd soulseek-research

# Create environment file for database.yml
cat > .env << EOF
DB_PASSWORD=${db_password}
EOF

# Start database
docker-compose -f database.yml up -d

# Wait for database to be ready
sleep 10

# Create database tables
docker exec $(docker-compose -f database.yml ps -q database) psql -U soulseek -d soulseek -c "
CREATE TABLE IF NOT EXISTS searches (
    id SERIAL PRIMARY KEY,
    client_id VARCHAR(255),
    timestamp TIMESTAMPTZ,
    username TEXT,
    query TEXT
);
CREATE TABLE IF NOT EXISTS archives (
    id SERIAL PRIMARY KEY,
    month VARCHAR(7),
    file_path TEXT,
    record_count INTEGER,
    file_size BIGINT,
    archived_at TIMESTAMPTZ,
    deleted BOOLEAN DEFAULT FALSE
);

-- Cumulative stats table: stores all-time totals including archived data
CREATE TABLE IF NOT EXISTS stats_cumulative (
    id INTEGER PRIMARY KEY DEFAULT 1,
    total_searches BIGINT DEFAULT 0,
    total_users BIGINT DEFAULT 0,
    total_queries BIGINT DEFAULT 0,
    total_search_pairs BIGINT DEFAULT 0,
    first_search TIMESTAMPTZ,
    last_search TIMESTAMPTZ,
    client_totals JSONB DEFAULT '{}',
    last_archive_month VARCHAR(7),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    CONSTRAINT single_row CHECK (id = 1)
);

-- Initialize cumulative stats row if not exists
INSERT INTO stats_cumulative (id) VALUES (1) ON CONFLICT (id) DO NOTHING;

-- Period-specific precomputed statistics tables
-- These store pre-aggregated top queries
-- for each week/month to enable fast period page generation

CREATE TABLE IF NOT EXISTS period_top_queries (
    id SERIAL PRIMARY KEY,
    period_type VARCHAR(10) NOT NULL,  -- 'week' or 'month'
    period_id VARCHAR(20) NOT NULL,     -- '2026-01' or '2026-W04'
    query_normalized TEXT NOT NULL,
    unique_users INTEGER NOT NULL,
    total_searches INTEGER NOT NULL,
    rank INTEGER NOT NULL,
    UNIQUE(period_type, period_id, query_normalized)
);

CREATE INDEX IF NOT EXISTS idx_period_top_queries_lookup
ON period_top_queries(period_type, period_id, rank);

CREATE TABLE IF NOT EXISTS period_summary_stats (
    period_type VARCHAR(10) NOT NULL,  -- 'week', 'month', or 'all_time'
    period_id VARCHAR(20) NOT NULL,     -- '2026-01', '2026-W04', or 'all_time'
    unique_queries INTEGER NOT NULL,
    unique_pairs INTEGER NOT NULL,
    total_searches BIGINT DEFAULT 0,
    total_users INTEGER DEFAULT 0,
    first_date DATE,
    last_date DATE,
    PRIMARY KEY (period_type, period_id)
);

-- Permanent table for archived daily client stats (tiny, ~4 rows/day)
-- Preserves mv_daily_stats data after searches are deleted
CREATE TABLE IF NOT EXISTS daily_client_stats (
    client_id VARCHAR(255) NOT NULL,
    date DATE NOT NULL,
    search_count INTEGER NOT NULL,
    unique_users INTEGER NOT NULL,
    PRIMARY KEY (client_id, date)
);

-- Per-query daily statistics for query detail pages
-- Stores daily search_count and unique_users for queries with 35+ all-time users
CREATE TABLE IF NOT EXISTS query_daily_stats (
    query_normalized TEXT NOT NULL,
    date DATE NOT NULL,
    search_count INTEGER NOT NULL,
    unique_users INTEGER NOT NULL,
    UNIQUE(query_normalized, date)
);

CREATE INDEX IF NOT EXISTS idx_query_daily_stats_query
ON query_daily_stats(query_normalized);
"

# Create materialized views for fast stats generation
echo "Creating materialized views..."
docker exec $(docker-compose -f database.yml ps -q database) psql -U soulseek -d soulseek -c "
-- Daily deduplicated search tuples for fast period stats computation
-- Reduces ~95M rows to ~5-15M (date, username, query_normalized, search_count)
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_search_tuples AS
SELECT
    DATE(timestamp) AS date,
    username,
    LOWER(TRIM(query)) AS query_normalized,
    COUNT(*) AS search_count
FROM searches
GROUP BY DATE(timestamp), username, LOWER(TRIM(query));

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_daily_search_tuples_unique
ON mv_daily_search_tuples (date, username, query_normalized);

-- Daily stats by client (for time-series charts)
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_stats AS
SELECT
    client_id,
    DATE(timestamp) as date,
    COUNT(*) as search_count,
    COUNT(DISTINCT username) as unique_users
FROM searches
GROUP BY client_id, DATE(timestamp)
ORDER BY date, client_id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_daily_stats_unique
ON mv_daily_stats (date, client_id);

-- NOTE: mv_top_queries, mv_query_length_dist, mv_summary_stats have been removed.
-- Their data is now computed by refresh_period_stats.py (using polars over archived
-- Parquet + live MV data) and stored in period_top_queries
-- and period_summary_stats with period_type='all_time'.
"

# Build image for local / Germany client (repo already cloned above)
docker build -t soulseek-research:latest .

# Create client environment file
cat > client.env << EOF
DATABASE_URL=postgresql+asyncpg://soulseek:${db_password}@172.17.0.1:5432/soulseek
SOULSEEK_USERNAME=${germany_username}
SOULSEEK_PASSWORD=${germany_password}
CLIENT_ID=germany
ENCRYPTION_KEY=${encryption_key}
EOF

# Start client with restart policy and port mapping
docker run -d \
  --name soulseek-client \
  --restart unless-stopped \
  -p 60000:60000 \
  -p 60001:60001 \
  --log-opt max-size=50m \
  --log-opt max-file=3 \
  --env-file /opt/soulseek-research/client.env \
  soulseek-research:latest

# Create archive script
cat > /usr/local/bin/weekly-archive.sh << 'ARCHIVE_SCRIPT'
#!/bin/bash
cd /opt/soulseek-research

# Wait for the nightly refresh / weekly archive so they never run at the same time
exec 9>/var/lock/soulseek-pipeline.lock
flock 9

# Build archive command
DB_URL="postgresql://soulseek:${db_password}@localhost:5432/soulseek"

# Run archive using Docker
docker run --rm \
  --network=host \
  -v /opt/archives:/archives \
  -e DATABASE_URL="$DB_URL" \
  -e ARCHIVE_PATH=/archives \
  -e DELETE_AFTER_ARCHIVE=true \
  -e PYTHONUNBUFFERED=1 \
  --env-file /opt/soulseek-research/.env \
  soulseek-research:latest \
  uv run python /app/scripts/archive.py \
  >> /var/log/soulseek-archive-output.log 2>&1
EXIT_CODE=$?

if [ $EXIT_CODE -eq 0 ]; then
    echo "$(date): Weekly archive completed" >> /var/log/soulseek-archive.log
else
    echo "$(date): Weekly archive FAILED (exit code $EXIT_CODE)" >> /var/log/soulseek-archive.log
fi
ARCHIVE_SCRIPT

chmod +x /usr/local/bin/weekly-archive.sh

# Create view refresh script
cat > /usr/local/bin/refresh-views.sh << 'REFRESH_SCRIPT'
#!/bin/bash
# Refresh materialized views for stats generation
# Runs daily at midnight UTC (before period stats at 1 AM)
#
# mv_daily_search_tuples is dropped and committed before it is recreated, so the
# rebuild needs disk space for one copy only. If the CREATE fails the view is
# missing until the next night, and the period stats and archive fail loudly.
# mv_daily_stats is small enough for REFRESH CONCURRENTLY.

cd /opt/soulseek-research

DB_CONTAINER=$(docker-compose -f database.yml ps -q database)

docker exec $DB_CONTAINER psql -U soulseek -d soulseek -v ON_ERROR_STOP=1 -c "
DROP MATERIALIZED VIEW IF EXISTS mv_daily_search_tuples;
" && docker exec $DB_CONTAINER psql -U soulseek -d soulseek -v ON_ERROR_STOP=1 -c "
BEGIN;
CREATE MATERIALIZED VIEW mv_daily_search_tuples AS
SELECT date(timestamp) AS date,
       username,
       lower(trim(query)) AS query_normalized,
       count(*) AS search_count
FROM searches
GROUP BY date(timestamp), username, lower(trim(query));
CREATE UNIQUE INDEX idx_mv_daily_search_tuples_unique
ON mv_daily_search_tuples (date, username, query_normalized);
COMMIT;
"

if [ $? -eq 0 ]; then
    echo "$(date): mv_daily_search_tuples recreated" >> /var/log/soulseek-views.log
else
    echo "$(date): ERROR recreating mv_daily_search_tuples" >> /var/log/soulseek-views.log
fi

docker exec $DB_CONTAINER psql -U soulseek -d soulseek -c "
REFRESH MATERIALIZED VIEW CONCURRENTLY mv_daily_stats;
"

if [ $? -eq 0 ]; then
    echo "$(date): mv_daily_stats refreshed" >> /var/log/soulseek-views.log
else
    echo "$(date): ERROR refreshing mv_daily_stats" >> /var/log/soulseek-views.log
fi
REFRESH_SCRIPT

chmod +x /usr/local/bin/refresh-views.sh

# Create period stats refresh script
cat > /usr/local/bin/refresh-period-stats.sh << 'PERIOD_STATS_SCRIPT'
#!/bin/bash
# Refresh period-specific precomputed statistics
# Runs daily at 1 AM UTC (after view refresh at midnight, before GitHub Actions at 6 AM)

cd /opt/soulseek-research

# Wait for the nightly refresh / weekly archive so they never run at the same time
exec 9>/var/lock/soulseek-pipeline.lock
flock 9

DB_URL="postgresql://soulseek:$(grep DB_PASSWORD .env | cut -d= -f2)@localhost:5432/soulseek"

# Run period stats refresh using Docker, capturing output
docker run --rm \
  --memory=12g \
  --network=host \
  -v /opt/archives:/archives \
  -e DATABASE_URL="$DB_URL" \
  -e ARCHIVE_PATH=/archives \
  -e PYTHONUNBUFFERED=1 \
  soulseek-research:latest \
  uv run python /app/scripts/refresh_period_stats.py \
  >> /var/log/soulseek-period-stats-output.log 2>&1
EXIT_CODE=$?

if [ $EXIT_CODE -eq 0 ]; then
    echo "$(date): Period stats refreshed" >> /var/log/soulseek-period-stats.log
else
    echo "$(date): Period stats FAILED (exit code $EXIT_CODE)" >> /var/log/soulseek-period-stats.log
fi
PERIOD_STATS_SCRIPT

chmod +x /usr/local/bin/refresh-period-stats.sh

# Set up cron jobs:
# - Weekly archive: Sunday 2 AM
# - Daily view refresh: midnight (takes ~2h)
# - Daily period stats refresh: 1 AM (takes ~4h, must finish before GitHub Actions at 6 AM)
(
echo "0 2 * * 0 /usr/local/bin/weekly-archive.sh"
echo "0 0 * * * /usr/local/bin/refresh-views.sh"
echo "0 1 * * * /usr/local/bin/refresh-period-stats.sh"
) | crontab -

# View refresh log rotation
cat > /etc/logrotate.d/soulseek-views << EOF
/var/log/soulseek-views.log {
    rotate 30
    daily
    compress
    missingok
    delaycompress
}
EOF

# Period stats log rotation
cat > /etc/logrotate.d/soulseek-period-stats << EOF
/var/log/soulseek-period-stats.log /var/log/soulseek-period-stats-output.log {
    rotate 30
    daily
    compress
    missingok
    delaycompress
}
EOF

# Set up log rotation
cat > /etc/logrotate.d/docker << EOF
/var/lib/docker/containers/*/*-json.log {
    rotate 7
    daily
    compress
    size 50M
    missingok
    delaycompress
    copytruncate
}
EOF

# Archive log rotation
cat > /etc/logrotate.d/soulseek-archive << EOF
/var/log/soulseek-archive.log {
    rotate 12
    monthly
    compress
    missingok
    delaycompress
}
EOF