<?php
declare(strict_types=1);

namespace App\Console\Commands\Tmp;

use App\Enum\Aggregators\Aggregator;
use App\Services\ClickHouse\ClickHouse;
use DateTime;
use Illuminate\Console\Command;
use Illuminate\Database\Connection;
use Illuminate\Database\DatabaseManager;

class TmpClickHouseSendingPhonesTests extends Command
{
    protected $signature = 'tmp:clickhouse:sending-phones-tests
        {--table=outgoing_sms : Table name}
        {--accounts=1000 : Unique accounts count}
        {--senders=100 : Unique senders count}
        {--gateways=100 : Unique gateways count}
        {--drop : Truncate table before insert (default: No)}
        {--pg : Run using Postgres (default: Clickhouse)}
        {--partitions : Create partitions (default: No)}
        {--phone= : Filter by phone}
        {--date= : Filter by date}
        {--years_back=1 : Generate for N years back}
        {--rows_per_month=300000000 : Generate N rows per month}
        {--insert_batch_size=10000000 : Insert batch size}
        {--limit=10 : Limit results}';

    protected $description = 'Generate test data for outgoing sms messages and queries tests';

    private readonly Connection $pg;

    public function __construct(
        private readonly ClickHouse $ch,
        DatabaseManager $db,
    )
    {
        $this->pg = $db->connection();

        parent::__construct();
    }

    public function handle(): void
    {
        $this->create();
        $this->generate();
        $this->tests();
    }

    private function create(): void
    {
        $table = $this->option('table');
        $pg = (bool) $this->option('pg');
        $partitions = (bool) $this->option('partitions');

        if ($partitions) {
            $this->info("Partitions is not supported yet, skipping...");
        }

        $label = $pg ? 'Postgres' : 'Clickhouse';
        $this->info("Starting $label table creation...");

        if ($pg) {
            $this->pg->statement("
                CREATE TABLE IF NOT EXISTS $table
                (
                    account_id INTEGER NOT NULL,
                    gateway TEXT NOT NULL,
                    phone BIGINT NOT NULL,
                    created_at TIMESTAMP NOT NULL,
                    sender TEXT NOT NULL
                )
                -- PARTITION BY RANGE (created_at)
                ;
            ");
            $this->pg->statement("
                DROP INDEX IF EXISTS {$table}_idx_main;
            ");
        } else {
            $this->ch->statement("
                CREATE TABLE IF NOT EXISTS $table
                (
                    account_id UInt16,
                    gateway LowCardinality(String),
                    phone UInt64,
                    created_at DateTime,
                    sender LowCardinality(String)
                )
                ENGINE = MergeTree()
                -- PARTITION BY toYYYYMM(created_at)
                ORDER BY (created_at, phone, account_id, sender, gateway);
            ");
        }

        $this->info("✅ Finished $label table creation");
    }

    private function generate(): void
    {
        $accounts = (int) $this->option('accounts');
        $sendersCount = (int) $this->option('senders');
        $gatewaysCount = (int) $this->option('gateways');
        $drop = (bool) $this->option('drop');
        $yearsBack = (int) $this->option('years_back');
        $rowsPerMonth = (int) $this->option('rows_per_month');
        $batchSize = min((int) $this->option('insert_batch_size'), (int) $this->option('rows_per_month'));
        $date = $this->option('date') ?: (new DateTime())->format('Y-m-d');
        $table = $this->option('table');
        $pg = (bool) $this->option('pg');

        $label = $pg ? 'Postgres' : 'Clickhouse';
        $this->info("Starting $label data generation...");
        $this->line("Accounts: $accounts, Senders: $sendersCount, Gateways: $gatewaysCount");
        $this->line("Years back: $yearsBack, Rows per month: $rowsPerMonth");

        // Generate dynamic arrays
        $gatewayValues = array_values(Aggregator::toArray());
        $senders = array_map(fn ($i) => "sender_$i", range(1, $sendersCount));
        $gateways = array_map(
            fn ($i) => $gatewayValues[mt_rand(0, count($gatewayValues) - 1)],
            range(1, $gatewaysCount)
        );

        if ($pg) {
            $sendersSql = "ARRAY[" . implode(',', array_map(fn ($s) => "'$s'", $senders)) . "]";
            $gatewaysSql = "ARRAY[" . implode(',', array_map(fn ($g) => "'$g'", $gateways)) . "]";
        } else {
            $sendersSql = "['" . implode("','", $senders) . "']";
            $gatewaysSql = "['" . implode("','", $gateways) . "']";
        }

        if ($drop) {
            $this->warn("Truncating $table table...");
            if ($pg) {
                $this->pg->statement("TRUNCATE TABLE $table");
            } else {
                $this->ch->statement("TRUNCATE TABLE $table");
            }
        }

        $this->info("Generating data for last $yearsBack years...");
        $startTime = microtime(true);

        $endDate = new DateTime($date);
        $startDate = (clone $endDate)->modify("-$yearsBack years");

        // --- Build months list ---
        $months = [];
        $current = clone $startDate;
        while ($current < $endDate) {
            $months[] = clone $current;
            $current->modify('first day of next month');
        }

        foreach ($months as $monthStartDt) {
            $monthStart = $monthStartDt->format('Y-m-01 00:00:00');
            $monthEndDt = (clone $monthStartDt)->modify('first day of next month');
            $monthEnd = $monthEndDt->format('Y-m-01 00:00:00');

            $this->info("Generating $rowsPerMonth rows for month " . $monthStartDt->format('Y-m'));

            $batches = (int) ceil($rowsPerMonth / $batchSize);

            for ($i = 0; $i < $batches; $i++) {
                $currentOffset = $i * $batchSize;
                $currentBatchSize = min($batchSize, $rowsPerMonth - $currentOffset);

                $this->info("  Batch " . ($i + 1) . "/$batches: inserting $currentBatchSize rows...");

                if ($pg) {
                    $this->pg->statement("
                        INSERT INTO $table
                        (
                            account_id,
                            gateway,
                            phone,
                            created_at,
                            sender
                        )
                        SELECT
                            (random() * {$accounts})::INT AS account_id,
                            ({$gatewaysSql})[(floor(random() * {$gatewaysCount}) + 1)::INT] AS gateway,
                            1000000000 + gs + $currentOffset AS phone,
                            to_timestamp(extract(epoch from timestamp '$monthStart') + random() * (extract(epoch from timestamp '$monthEnd') - extract(epoch from timestamp '$monthStart'))) AS created_at,
                            ({$sendersSql})[(floor(random() * {$sendersCount}) + 1)::INT] AS sender
                        FROM generate_series(0, $currentBatchSize - 1) AS gs
                    ");
                } else {
                    $this->ch->statement("
                        INSERT INTO $table
                        (
                            account_id,
                            gateway,
                            phone,
                            created_at,
                            sender
                        )
                        SELECT
                        rand64(number) % {$accounts} AS account_id,
                        arrayElement({$gatewaysSql}, (rand64(number + 1) % {$gatewaysCount}) + 1) AS gateway,
                        1000000000 + number + $currentOffset AS phone,
                        toDateTime(toUnixTimestamp('$monthStart') + randCanonical() * (toUnixTimestamp('$monthEnd') - toUnixTimestamp('$monthStart'))) AS created_at,
                        arrayElement({$sendersSql}, (rand64(number + 2) % {$sendersCount}) + 1) AS sender
                    FROM numbers($currentBatchSize)
                    ");
                }
            }
        }

        $duration = round(microtime(true) - $startTime, 2);
        $this->info("✅ Finished $label data generating for " . count($months) . " months in {$duration}s");

        if ($pg) {
            $this->pg->statement("
                CREATE INDEX IF NOT EXISTS {$table}_idx_main
                ON $table (created_at, phone, account_id, sender, gateway);
            ");
        }

        // --- Statistics & metrics ---
        if ($pg) {
            $count = $this->pg->select("SELECT COUNT(*) AS cnt FROM $table")[0]->cnt;
        } else {
            $count = $this->ch->select("SELECT count() as cnt FROM $table")[0]->cnt;
        }

        if ($pg) {
            $disk = $this->pg->select("SELECT pg_size_pretty(pg_total_relation_size('$table')) AS size")[0]->size;
        } else {
            $disk = $this->ch->select("SELECT formatReadableSize(sum(bytes_on_disk)) AS size FROM system.parts WHERE table = '$table' AND active = 1")[0]->size;
        }
        $this->line("Total rows in table: $count");
        $this->line("Disk space used: $disk");

        // --- Render 10 random records ---
        if ($pg) {
            $randomRecords = $this->pg->select("SELECT * FROM $table ORDER BY random() LIMIT 10");
        } else {
            $randomRecords = $this->ch->select("SELECT * FROM $table ORDER BY rand() LIMIT 10");
        }

        if ($randomRecords) {
            $this->info("\n10 random records:");
            $this->table(array_keys(get_object_vars($randomRecords[0])), array_map(fn ($obj) => get_object_vars($obj), $randomRecords));
        } else {
            $this->warn("No records found in $table.");
        }
    }

    public function tests(): void
    {
        $limit = (int) $this->option('limit');
        $phone = $this->option('phone'); // optional, may be null
        $date = $this->option('date') ?: (new DateTime())->format('Y-m-d');
        $table = $this->option('table');
        $pg = (bool) $this->option('pg');

        $this->line("=== Sending Phones Metrics Tests ===");

        // Example period
        $dt = new DateTime($date);

        // --- Day ---
        $dayStart = $dt->format('Y-m-d 00:00:00');
        $dayEndDt = (clone $dt)->modify('+1 day');
        $dayEnd = $dayEndDt->format('Y-m-d 00:00:00');

        // --- ISO Week ---
        $year = (int) $dt->format('o'); // ISO week-numbering year
        $week = (int) $dt->format('W');

        $weekStartDt = (clone $dt)->modify('Monday this week');
        $weekStart = $weekStartDt->format('Y-m-d 00:00:00');

        $weekEndDt = (clone $weekStartDt)->modify('+7 days');
        $weekEnd = $weekEndDt->format('Y-m-d 00:00:00');

        // --- Month ---
        $monthStart = $dt->format('Y-m-01 00:00:00');
        $monthEndDt = (clone $dt)->modify('first day of next month');
        $monthEnd = $monthEndDt->format('Y-m-01 00:00:00');

        // --- Periods config ---
        $periods = [
            'day' => ['label' => "day $dayStart", 'start' => $dayStart, 'end' => $dayEnd],
            'week' => ['label' => "week $year-W$week", 'start' => $weekStart, 'end' => $weekEnd],
            'month' => ['label' => "month " . $dt->format('Y-m'), 'start' => $monthStart, 'end' => $monthEnd],
        ];
        $limitExpr = "LIMIT $limit";

        foreach ($periods as $p) {
            $timeFilter = "created_at >= '{$p['start']}' AND created_at < '{$p['end']}'";
            $phoneFilter = $phone ? "AND phone = {$phone}" : "";

            if ($pg) {
                $this->runQuery(
                    "Counts by phone for {$p['label']}",
                    "SELECT phone, COUNT(*) AS cnt
                     FROM $table
                     WHERE $timeFilter $phoneFilter
                     GROUP BY phone
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by phone (top-N) for {$p['label']}",
                    "SELECT phone, COUNT(*) AS cnt
                     FROM $table
                     WHERE $timeFilter $phoneFilter
                     GROUP BY phone
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count for {$p['label']}",
                    "SELECT COUNT(DISTINCT phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by account and phone for {$p['label']}",
                    "SELECT account_id, phone, COUNT(*) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id, phone
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by account and phone (top-N) for {$p['label']}",
                    "SELECT account_id, phone, COUNT(*) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id, phone
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by account for {$p['label']}",
                    "SELECT account_id, COUNT(DISTINCT phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by account (top-N) for {$p['label']}",
                    "SELECT account_id, COUNT(DISTINCT phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by gateway, sender and phone for {$p['label']}",
                    "SELECT gateway, sender, phone, COUNT(*) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender, phone
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by gateway, sender and phone (top-N) for {$p['label']}",
                    "SELECT gateway, sender, phone, COUNT(*) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender, phone
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by gateway and sender for {$p['label']}",
                    "SELECT gateway, sender, COUNT(DISTINCT phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by gateway and sender (top-N) for {$p['label']}",
                    "SELECT gateway, sender, COUNT(DISTINCT phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender
                     ORDER BY cnt DESC
                     $limitExpr"
                );
            } else {
                $this->runQuery(
                    "Counts by phone for {$p['label']}",
                    "SELECT phone, count() AS cnt
                     FROM $table
                     WHERE $timeFilter $phoneFilter
                     GROUP BY phone
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by phone (top-N) for {$p['label']}",
                    "SELECT phone, count() AS cnt
                     FROM $table
                     WHERE $timeFilter $phoneFilter
                     GROUP BY phone
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count for {$p['label']}",
                    "SELECT countDistinct(phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by account and phone for {$p['label']}",
                    "SELECT account_id, phone, count() AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id, phone
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by account and phone (top-N) for {$p['label']}",
                    "SELECT account_id, phone, count() AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id, phone
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by account for {$p['label']}",
                    "SELECT account_id, countDistinct(phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by account (top-N) for {$p['label']}",
                    "SELECT account_id, countDistinct(phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY account_id
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by gateway, sender and phone for {$p['label']}",
                    "SELECT gateway, sender, phone, count() AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender, phone
                     $limitExpr"
                );

                $this->runQuery(
                    "Counts by gateway, sender and phone (top-N) for {$p['label']}",
                    "SELECT gateway, sender, count() AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender, phone
                     ORDER BY cnt DESC
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by gateway and sender for {$p['label']}",
                    "SELECT gateway, sender, countDistinct(phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender
                     $limitExpr"
                );

                $this->runQuery(
                    "Unique phones count by gateway and sender (top-N) for {$p['label']}",
                    "SELECT gateway, sender, countDistinct(phone) AS cnt
                     FROM $table
                     WHERE $timeFilter
                     GROUP BY gateway, sender
                     ORDER BY cnt DESC
                     $limitExpr"
                );
            }
        }
    }

    private function runQuery(string $title, string $sql): void
    {
        $pg = (bool) $this->option('pg');
        $this->info("\n=== $title ===");

        // Print the SQL query
        $this->line("<fg=yellow;options=bold>SQL:</> $sql");

        $startTime = microtime(true);

        if ($pg) {
            $result = $this->pg->select($sql);
        } else {
            $result = $this->ch->select($sql);
        }

        $duration = round((microtime(true) - $startTime) * 1000, 2); // ms

        // Output results
        if ($result) {
            $this->table(array_keys(get_object_vars($result[0])), array_map(fn ($obj) => get_object_vars($obj), $result));
        } else {
            $this->warn('No results');
        }

        $this->line("⏱ Time: {$duration} ms");
    }
}
