<?php
declare(strict_types=1);

/**
 * 独立 TG 预警群管理与限流轮询发送服务（PHP 常驻 getUpdates 长轮询版）
 *
 * 启动方式：
 *   编辑同目录 .env 后执行 php bot.php poll
 */

function tg_alert_load_dotenv(string $path): void
{
    if (!is_file($path)) {
        return;
    }

    $lines = file($path, FILE_IGNORE_NEW_LINES);
    if ($lines === false) {
        throw new RuntimeException("无法读取环境配置文件: {$path}");
    }

    foreach ($lines as $lineNumber => $line) {
        $line = trim($line);
        if ($line === '' || str_starts_with($line, '#')) {
            continue;
        }
        if (str_starts_with($line, 'export ')) {
            $line = ltrim(substr($line, 7));
        }
        if (!preg_match('/^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$/', $line, $matches)) {
            throw new RuntimeException('环境配置格式错误: ' . $path . ':' . ($lineNumber + 1));
        }

        $name = $matches[1];
        $value = trim($matches[2]);
        if (strlen($value) >= 2) {
            $first = $value[0];
            $last = $value[strlen($value) - 1];
            if (($first === '"' && $last === '"') || ($first === "'" && $last === "'")) {
                $value = substr($value, 1, -1);
            }
        }

        if (getenv($name) === false) {
            putenv($name . '=' . $value);
            $_ENV[$name] = $value;
            $_SERVER[$name] = $value;
        }
    }
}

tg_alert_load_dotenv(__DIR__ . '/.env');

final class TgAlertService
{
    private PDO $pdo;
    private string $dbPath;
    private int $defaultRetryAfter;
    private int $maxSendRetries;
    private int $maxSleepSeconds;
    private bool $respectRetryAfterSleep;
    private int $pollTimeout;
    private int $sessionTtl;
    /** @var array<int, string> */
    private array $adminChatIds;
    private ?string $controllerBotToken;
    /** @var callable|null */
    private $fallbackHandler;
    private bool $shouldStop = false;

    /**
     * @param array{
     *   db_path?: string,
     *   default_retry_after?: int,
     *   max_send_retries?: int,
     *   max_sleep_seconds?: int,
     *   respect_retry_after_sleep?: bool,
     *   poll_timeout?: int,
     *   session_ttl?: int,
     *   admin_chat_ids?: array<int, int|string>,
     *   controller_bot_token?: ?string,
     *   fallback_handler?: callable|null
     * } $config
     */
    public function __construct(array $config = [])
    {
        $envDbPath = getenv('TG_ALERT_DB');
        if (array_key_exists('db_path', $config)) {
            $this->dbPath = (string)$config['db_path'];
        } elseif ($envDbPath !== false && trim($envDbPath) !== '') {
            $this->dbPath = trim($envDbPath);
        } else {
            $this->dbPath = self::defaultDbPath();
        }
        $this->defaultRetryAfter = max(1, (int)($config['default_retry_after'] ?? (getenv('TG_DEFAULT_RETRY_AFTER') ?: 30)));
        $this->maxSendRetries = max(1, (int)($config['max_send_retries'] ?? (getenv('TG_MAX_SEND_RETRIES') ?: 10)));
        $this->maxSleepSeconds = max(1, (int)($config['max_sleep_seconds'] ?? (getenv('TG_MAX_SLEEP_SECONDS') ?: 60)));
        $respectRetryAfterSleep = $config['respect_retry_after_sleep'] ?? (getenv('TG_RESPECT_RETRY_AFTER_SLEEP') ?: 'true');
        $respectRetryAfterSleep = filter_var($respectRetryAfterSleep, FILTER_VALIDATE_BOOLEAN, FILTER_NULL_ON_FAILURE);
        if ($respectRetryAfterSleep === null) {
            throw new InvalidArgumentException('respect_retry_after_sleep 必须是布尔值，或设置 TG_RESPECT_RETRY_AFTER_SLEEP=true/false');
        }
        $this->respectRetryAfterSleep = $respectRetryAfterSleep;
        $this->pollTimeout = max(1, min(60, (int)($config['poll_timeout'] ?? (getenv('TG_POLL_TIMEOUT') ?: 15))));
        $this->sessionTtl = max(60, (int)($config['session_ttl'] ?? (getenv('TG_SESSION_TTL') ?: 600)));
        $adminChatIds = $config['admin_chat_ids'] ?? explode(',', getenv('TG_ALERT_ADMIN_CHATS') ?: '');
        $this->adminChatIds = array_values(array_filter(
            array_map(static fn($v): string => trim((string)$v), $adminChatIds),
            static fn(string $v): bool => $v !== ''
        ));
        $controllerBotToken = $config['controller_bot_token'] ?? getenv('TG_CONTROLLER_BOT_TOKEN');
        $this->controllerBotToken = $controllerBotToken !== false && $controllerBotToken !== null && trim((string)$controllerBotToken) !== ''
            ? trim((string)$controllerBotToken)
            : null;
        $this->fallbackHandler = $config['fallback_handler'] ?? null;

        $this->initDb();
    }

    private static function defaultDbPath(): string
    {
        return __DIR__
            . DIRECTORY_SEPARATOR . 'sqlite'
            . DIRECTORY_SEPARATOR . 'tg_alert.sqlite';
    }

    public static function make(array $config = []): self
    {
        return new self($config);
    }

    public function getPdo(): PDO
    {
        return $this->pdo;
    }

    /**
     * @return array{
     *   hostname: string,
     *   cpu_cores: int,
     *   cpu_usage_percent: float,
     *   memory_total_kib: int,
     *   memory_available_kib: int,
     *   tcp_established: int,
     *   tcp_listening: int,
     *   load_average: array{float, float, float},
     *   uptime_seconds: int
     * }
     */
    public static function getServerStatus(): array
    {
        if (PHP_OS_FAMILY !== 'Linux') {
            throw new RuntimeException('服务器状态查询目前仅支持 Linux');
        }

        $cpuStart = self::readCpuCounters();
        sleep(1);
        $cpuEnd = self::readCpuCounters();
        $totalDelta = $cpuEnd['total'] - $cpuStart['total'];
        if ($totalDelta <= 0) {
            throw new RuntimeException('无法计算 CPU 使用率');
        }
        $idleDelta = $cpuEnd['idle'] - $cpuStart['idle'];
        $cpuUsage = max(0.0, min(100.0, (1 - ($idleDelta / $totalDelta)) * 100));

        $memoryContents = file_get_contents('/proc/meminfo');
        if ($memoryContents === false) {
            throw new RuntimeException('无法读取 /proc/meminfo');
        }
        preg_match_all('/^([A-Za-z_]+):\s+(\d+)\s+kB$/m', $memoryContents, $memoryMatches);
        $memory = array_combine($memoryMatches[1], array_map('intval', $memoryMatches[2]));
        $memoryTotal = $memory['MemTotal'] ?? 0;
        $memoryAvailable = $memory['MemAvailable']
            ?? (($memory['MemFree'] ?? 0) + ($memory['Buffers'] ?? 0) + ($memory['Cached'] ?? 0));
        if ($memoryTotal <= 0) {
            throw new RuntimeException('无法解析服务器内存信息');
        }
        $memoryAvailable = min($memoryTotal, $memoryAvailable);

        $tcpCounts = self::readTcpConnectionCounts();
        $loadAverage = sys_getloadavg();
        if (!is_array($loadAverage) || count($loadAverage) < 3) {
            throw new RuntimeException('无法读取系统负载');
        }
        $uptimeContents = file_get_contents('/proc/uptime');
        if ($uptimeContents === false || !preg_match('/^(\d+(?:\.\d+)?)/', $uptimeContents, $uptimeMatch)) {
            throw new RuntimeException('无法读取服务器运行时间');
        }
        $hostname = gethostname();
        if ($hostname === false) {
            throw new RuntimeException('无法读取服务器主机名');
        }

        return [
            'hostname' => $hostname,
            'cpu_cores' => $cpuStart['cores'],
            'cpu_usage_percent' => $cpuUsage,
            'memory_total_kib' => $memoryTotal,
            'memory_available_kib' => $memoryAvailable,
            'tcp_established' => $tcpCounts['established'],
            'tcp_listening' => $tcpCounts['listening'],
            'load_average' => [
                (float)$loadAverage[0],
                (float)$loadAverage[1],
                (float)$loadAverage[2],
            ],
            'uptime_seconds' => (int)(float)$uptimeMatch[1],
        ];
    }

    public static function getServerStatusText(): string
    {
        $status = self::getServerStatus();
        $memoryTotal = $status['memory_total_kib'] / 1024 / 1024;
        $memoryUsed = ($status['memory_total_kib'] - $status['memory_available_kib']) / 1024 / 1024;
        $uptime = $status['uptime_seconds'];

        $serverLines = [
            sprintf('服务器: %s', $status['hostname']),
            sprintf('CPU 使用率: %.1f%%（%d 核）', $status['cpu_usage_percent'], $status['cpu_cores']),
            sprintf('内存使用: %.2f / %.2f GiB（%.1f%%）', $memoryUsed, $memoryTotal, ($memoryUsed / $memoryTotal) * 100),
            sprintf('TCP 连接: %d 个已建立，%d 个监听', $status['tcp_established'], $status['tcp_listening']),
            sprintf('系统负载（1/5/15 分钟）: %.2f, %.2f, %.2f', ...$status['load_average']),
            sprintf(
                '运行时间: %d 天 %02d:%02d:%02d',
                intdiv($uptime, 86400),
                intdiv($uptime % 86400, 3600),
                intdiv($uptime % 3600, 60),
                $uptime % 60
            ),
        ];

        return implode(PHP_EOL, array_merge($serverLines, explode(PHP_EOL, self::getPhpStatusText())));
    }

    public static function getPhpStatusText(): string
    {
        if (PHP_OS_FAMILY !== 'Linux') {
            throw new RuntimeException('php 状态查询目前仅支持 Linux');
        }

        [$fpmProcesses, $fpmMasters] = self::readPhpFpmProcessCounts();
        $redisPorts = self::readConfiguredPorts('TG_PHP_REDIS_PORTS', [6379]);
        $mysqlPorts = self::readConfiguredPorts('TG_PHP_MYSQL_PORTS', [3306]);
        $clickHousePorts = self::readConfiguredPorts('TG_PHP_CLICKHOUSE_PORTS', [8123, 8443, 9000, 9440]);
        $redisConnections = self::countTcpConnectionsForPorts($redisPorts);
        $mysqlConnections = self::countTcpConnectionsForPorts($mysqlPorts);
        $clickHouseConnections = self::countTcpConnectionsForPorts($clickHousePorts);
        $swap = self::readSwapUsage();
        $unixSockets = self::readUnixSocketCounts();

        $diskTotal = disk_total_space(__DIR__);
        $diskFree = disk_free_space(__DIR__);
        if ($diskTotal === false || $diskFree === false || $diskTotal <= 0) {
            throw new RuntimeException('无法读取 bot.php 所在磁盘空间');
        }

        return implode(PHP_EOL, [
            sprintf(
                'PHP-FPM: %d 个 worker 进程，%d 个 master（FPM 使用进程，不是线程）',
                max(0, $fpmProcesses - $fpmMasters),
                $fpmMasters
            ),
            sprintf('Redis TCP 会话（端口 %s）: %d', implode(',', $redisPorts), $redisConnections),
            sprintf('MySQL TCP 会话（端口 %s）: %d', implode(',', $mysqlPorts), $mysqlConnections),
            sprintf('ClickHouse TCP 会话（端口 %s）: %d', implode(',', $clickHousePorts), $clickHouseConnections),
            sprintf(
                'Unix Socket（当前网络命名空间）: %d 个条目，%d 个已连接端点（一条连接通常有两个端点）',
                $unixSockets['total'],
                $unixSockets['connected_endpoints']
            ),
            sprintf('Swap 使用: %.2f / %.2f GiB', $swap['used_kib'] / 1024 / 1024, $swap['total_kib'] / 1024 / 1024),
            sprintf(
                '项目所在磁盘: 已用 %.2f / %.2f GiB，可用 %.2f GiB',
                ($diskTotal - $diskFree) / 1024 / 1024 / 1024,
                $diskTotal / 1024 / 1024 / 1024,
                $diskFree / 1024 / 1024 / 1024
            ),
        ]);
    }

    /**
     * @return array{int, int}
     */
    private static function readPhpFpmProcessCounts(): array
    {
        $processDirs = glob('/proc/[0-9]*', GLOB_ONLYDIR);
        if ($processDirs === false) {
            throw new RuntimeException('无法扫描 /proc 进程信息');
        }

        $processCount = 0;
        $masterCount = 0;
        foreach ($processDirs as $processDir) {
            $commPath = $processDir . '/comm';
            $comm = is_readable($commPath) ? file_get_contents($commPath) : false;
            if ($comm === false) {
                if (is_dir($processDir)) {
                    throw new RuntimeException("无法读取 {$commPath}，请检查 /proc 访问权限");
                }
                continue;
            }
            if (!str_contains(strtolower($comm), 'php-fpm')) {
                continue;
            }

            $cmdlinePath = $processDir . '/cmdline';
            $cmdline = is_readable($cmdlinePath) ? file_get_contents($cmdlinePath) : false;
            if ($cmdline === false) {
                if (is_dir($processDir)) {
                    throw new RuntimeException("无法读取 {$cmdlinePath}，无法区分 PHP-FPM master 和 worker");
                }
                continue;
            }
            $title = strtolower(str_replace("\0", ' ', $cmdline));
            $processCount++;
            if (str_contains($title, 'master process')) {
                $masterCount++;
            }
        }

        return [$processCount, $masterCount];
    }

    /**
     * @param array<int, int> $defaults
     * @return array<int, int>
     */
    private static function readConfiguredPorts(string $envName, array $defaults): array
    {
        $configuredPorts = getenv($envName);
        if ($configuredPorts === false || trim($configuredPorts) === '') {
            return $defaults;
        }

        $ports = [];
        foreach (explode(',', $configuredPorts) as $port) {
            $port = trim($port);
            if (!ctype_digit($port) || (int)$port < 1 || (int)$port > 65535) {
                throw new InvalidArgumentException("{$envName} 必须是逗号分隔的有效端口号");
            }
            $ports[] = (int)$port;
        }

        return array_values(array_unique($ports));
    }

    /**
     * @param array<int, int> $ports
     */
    private static function countTcpConnectionsForPorts(array $ports): int
    {
        $files = ['/proc/net/tcp'];
        if (is_file('/proc/net/tcp6')) {
            $files[] = '/proc/net/tcp6';
        }

        $connections = [];
        foreach ($files as $file) {
            $contents = file_get_contents($file);
            if ($contents === false) {
                throw new RuntimeException("无法读取 {$file}");
            }

            $lines = preg_split('/\r?\n/', trim($contents));
            foreach (array_slice($lines, 1) as $line) {
                if ($line === '') {
                    continue;
                }
                $fields = preg_split('/\s+/', trim($line));
                if (!isset($fields[1], $fields[2], $fields[3])) {
                    throw new RuntimeException("无法解析 {$file} 中的 TCP 会话");
                }
                if ($fields[3] !== '01') {
                    continue;
                }

                $localPort = hexdec(substr($fields[1], strrpos($fields[1], ':') + 1));
                $remotePort = hexdec(substr($fields[2], strrpos($fields[2], ':') + 1));
                if (!in_array($localPort, $ports, true) && !in_array($remotePort, $ports, true)) {
                    continue;
                }

                $endpoints = [$fields[1], $fields[2]];
                sort($endpoints, SORT_STRING);
                $connections[(str_ends_with($file, 'tcp6') ? 'tcp6:' : 'tcp4:') . implode('|', $endpoints)] = true;
            }
        }

        return count($connections);
    }

    /**
     * @return array{total_kib: int, used_kib: int}
     */
    private static function readSwapUsage(): array
    {
        $contents = file_get_contents('/proc/meminfo');
        if ($contents === false
            || !preg_match('/^SwapTotal:\s+(\d+)\s+kB$/m', $contents, $totalMatch)
            || !preg_match('/^SwapFree:\s+(\d+)\s+kB$/m', $contents, $freeMatch)
        ) {
            throw new RuntimeException('无法读取 Swap 使用情况');
        }

        $total = (int)$totalMatch[1];
        $free = min($total, (int)$freeMatch[1]);
        return ['total_kib' => $total, 'used_kib' => $total - $free];
    }

    /**
     * @return array{total: int, connected_endpoints: int}
     */
    private static function readUnixSocketCounts(): array
    {
        $contents = file_get_contents('/proc/net/unix');
        if ($contents === false) {
            throw new RuntimeException('无法读取 /proc/net/unix');
        }

        $lines = preg_split('/\r?\n/', trim($contents));
        if ($lines === false || !str_starts_with($lines[0] ?? '', 'Num')) {
            throw new RuntimeException('无法解析 /proc/net/unix');
        }

        $total = 0;
        $connectedEndpoints = 0;
        foreach (array_slice($lines, 1) as $line) {
            if ($line === '') {
                continue;
            }
            $fields = preg_split('/\s+/', trim($line));
            if (!isset($fields[5])) {
                throw new RuntimeException('无法解析 /proc/net/unix 中的 Socket 状态');
            }

            $total++;
            if ($fields[5] === '03') {
                $connectedEndpoints++;
            }
        }

        return ['total' => $total, 'connected_endpoints' => $connectedEndpoints];
    }

    /**
     * @return array{total: int, idle: int, cores: int}
     */
    private static function readCpuCounters(): array
    {
        $contents = file_get_contents('/proc/stat');
        if ($contents === false || !preg_match('/^cpu\s+(.+)$/m', $contents, $cpuMatch)) {
            throw new RuntimeException('无法读取 /proc/stat 中的 CPU 信息');
        }

        $values = array_map('intval', preg_split('/\s+/', trim($cpuMatch[1])));
        if (count($values) < 4) {
            throw new RuntimeException('无法解析 /proc/stat 中的 CPU 信息');
        }
        $values = array_slice($values, 0, 8);

        preg_match_all('/^cpu\d+\s/m', $contents, $coreMatches);
        return [
            'total' => array_sum($values),
            'idle' => $values[3] + ($values[4] ?? 0),
            'cores' => max(1, count($coreMatches[0])),
        ];
    }

    /**
     * @return array{established: int, listening: int}
     */
    private static function readTcpConnectionCounts(): array
    {
        $counts = ['established' => 0, 'listening' => 0];
        $files = ['/proc/net/tcp'];
        if (is_file('/proc/net/tcp6')) {
            $files[] = '/proc/net/tcp6';
        }

        foreach ($files as $file) {
            $contents = file_get_contents($file);
            if ($contents === false) {
                throw new RuntimeException("无法读取 {$file}");
            }
            $lines = preg_split('/\r?\n/', trim($contents));
            foreach (array_slice($lines, 1) as $line) {
                if ($line === '') {
                    continue;
                }
                $fields = preg_split('/\s+/', trim($line));
                if (!isset($fields[3])) {
                    throw new RuntimeException("无法解析 {$file} 中的 TCP 连接信息");
                }
                if ($fields[3] === '01') {
                    $counts['established']++;
                } elseif ($fields[3] === '0A') {
                    $counts['listening']++;
                }
            }
        }

        return $counts;
    }

    public function requestStop(): void
    {
        $this->shouldStop = true;
    }

    public static function maskToken(string $token): string
    {
        $t = trim($token);
        if ($t === '') {
            return '';
        }
        $len = function_exists('mb_strlen') ? mb_strlen($t) : strlen($t);
        if ($len <= 10) {
            return str_repeat('*', $len);
        }
        $prefix = function_exists('mb_substr') ? mb_substr($t, 0, 6) : substr($t, 0, 6);
        $suffix = function_exists('mb_substr') ? mb_substr($t, -4) : substr($t, -4);
        return $prefix . '****' . $suffix;
    }

    private function tightenDbPermissions(): void
    {
        if (PHP_OS_FAMILY === 'Windows') {
            return;
        }
        $dir = dirname($this->dbPath);
        if (is_dir($dir)) {
            @chmod($dir, 0750);
        }
        foreach ([$this->dbPath, $this->dbPath . '-wal', $this->dbPath . '-shm'] as $file) {
            if (is_file($file)) {
                @chmod($file, 0600);
            }
        }
    }

    private function initDb(): void
    {
        $dir = dirname($this->dbPath);
        if (!is_dir($dir) && !mkdir($dir, 0750, true) && !is_dir($dir)) {
            throw new RuntimeException("无法创建 SQLite 数据目录: {$dir}");
        }

        $this->pdo = new PDO('sqlite:' . $this->dbPath, null, null, [
            PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
            PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
        ]);

        $this->pdo->exec('PRAGMA journal_mode = WAL;');
        $this->pdo->exec('PRAGMA busy_timeout = 5000;');
        $this->pdo->exec('PRAGMA synchronous = NORMAL;');
        $this->pdo->exec('PRAGMA foreign_keys = ON;');

        $this->pdo->exec(<<<SQL
CREATE TABLE IF NOT EXISTS `tg_bot_group` (
  `id` INTEGER PRIMARY KEY AUTOINCREMENT,
  `name` VARCHAR(50) NOT NULL,
  `remark` VARCHAR(255) DEFAULT NULL,
  `created_at` INTEGER NOT NULL DEFAULT 0,
  `updated_at` INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS `tg_bot` (
  `id` INTEGER PRIMARY KEY AUTOINCREMENT,
  `group_id` INTEGER NOT NULL REFERENCES `tg_bot_group`(`id`) ON DELETE RESTRICT ON UPDATE CASCADE,
  `bot_name` VARCHAR(100) NOT NULL,
  `bot_username` VARCHAR(100) DEFAULT NULL,
  `bot_token` VARCHAR(255) NOT NULL,
  `status` INTEGER NOT NULL DEFAULT 1,
  `cooldown_until` INTEGER NOT NULL DEFAULT 0,
  `last_used_at` INTEGER NOT NULL DEFAULT 0,
  `last_error` VARCHAR(255) DEFAULT NULL,
  `created_at` INTEGER NOT NULL DEFAULT 0,
  `updated_at` INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS `idx_group_status_cooldown`
  ON `tg_bot` (`group_id`, `status`, `cooldown_until`);

CREATE INDEX IF NOT EXISTS `idx_last_used`
  ON `tg_bot` (`last_used_at`);

CREATE TABLE IF NOT EXISTS `tg_chat` (
  `id` INTEGER PRIMARY KEY AUTOINCREMENT,
  `chat_id` VARCHAR(100) NOT NULL,
  `chat_name` VARCHAR(100) NOT NULL,
  `bot_group_id` INTEGER NOT NULL REFERENCES `tg_bot_group`(`id`) ON DELETE RESTRICT ON UPDATE CASCADE,
  `status` INTEGER NOT NULL DEFAULT 1,
  `created_at` INTEGER NOT NULL DEFAULT 0,
  `updated_at` INTEGER NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS `uk_chat_id`
  ON `tg_chat` (`chat_id`);

CREATE INDEX IF NOT EXISTS `idx_bot_group_id`
  ON `tg_chat` (`bot_group_id`);

CREATE TABLE IF NOT EXISTS `tg_bot_state` (
  `k` VARCHAR(100) PRIMARY KEY,
  `v` TEXT NOT NULL,
  `updated_at` INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS `tg_bot_session` (
  `chat_id` VARCHAR(100) PRIMARY KEY,
  `step` VARCHAR(100) NOT NULL,
  `payload_json` TEXT NOT NULL,
  `expires_at` INTEGER NOT NULL DEFAULT 0,
  `updated_at` INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS `idx_session_expires_at`
  ON `tg_bot_session` (`expires_at`);
SQL);

        $count = (int)$this->pdo->query('SELECT COUNT(*) FROM `tg_bot_group`')->fetchColumn();
        if ($count === 0) {
            $now = time();
            $stmt = $this->pdo->prepare(
                'INSERT INTO `tg_bot_group` (`name`, `remark`, `created_at`, `updated_at`) VALUES (:name, :remark, :now, :now)'
            );
            $stmt->execute([
                ':name' => 'default',
                ':remark' => '默认预警机器人分组',
                ':now' => $now,
            ]);
        }

        $this->tightenDbPermissions();
    }

    /**
     * admin_chat_ids 为空时默认所有动作都不放行
     */
    public function isAdmin(string|int $chatId): bool
    {
        if ($this->adminChatIds === []) {
            return false;
        }
        return in_array((string)$chatId, $this->adminChatIds, true);
    }

    // =========================================================================
    // 轮询游标与多步上下文持久化（SQLite）
    // =========================================================================

    public function getState(string $key, ?string $default = null): ?string
    {
        $stmt = $this->pdo->prepare('SELECT `v` FROM `tg_bot_state` WHERE `k` = :k LIMIT 1');
        $stmt->execute([':k' => $key]);
        $val = $stmt->fetchColumn();
        return $val === false ? $default : (string)$val;
    }

    public function setState(string $key, string $value): void
    {
        $now = time();
        $stmt = $this->pdo->prepare(
            'INSERT INTO `tg_bot_state` (`k`, `v`, `updated_at`)
             VALUES (:k, :v, :now)
             ON CONFLICT(`k`) DO UPDATE SET
                `v` = excluded.`v`,
                `updated_at` = excluded.`updated_at`'
        );
        $stmt->execute([
            ':k' => $key,
            ':v' => $value,
            ':now' => $now,
        ]);
    }

    /** @param array<string, mixed> $payload */
    public function saveSession(string $chatId, string $step, array $payload = [], ?int $ttl = null): void
    {
        $now = time();
        $expiresAt = $now + ($ttl ?? $this->sessionTtl);
        $stmt = $this->pdo->prepare(
            'INSERT INTO `tg_bot_session` (`chat_id`, `step`, `payload_json`, `expires_at`, `updated_at`)
             VALUES (:chat_id, :step, :payload_json, :expires_at, :updated_at)
             ON CONFLICT(`chat_id`) DO UPDATE SET
                `step` = excluded.`step`,
                `payload_json` = excluded.`payload_json`,
                `expires_at` = excluded.`expires_at`,
                `updated_at` = excluded.`updated_at`'
        );
        $stmt->execute([
            ':chat_id' => $chatId,
            ':step' => $step,
            ':payload_json' => json_encode($payload, JSON_UNESCAPED_UNICODE) ?: '{}',
            ':expires_at' => $expiresAt,
            ':updated_at' => $now,
        ]);
    }

    /** @return array{step: string, payload: array<string, mixed>}|null */
    public function getSession(string $chatId): ?array
    {
        $this->purgeExpiredSessions();
        $stmt = $this->pdo->prepare(
            'SELECT `step`, `payload_json`, `expires_at`
             FROM `tg_bot_session`
             WHERE `chat_id` = :chat_id AND `expires_at` > :now
             LIMIT 1'
        );
        $stmt->execute([
            ':chat_id' => $chatId,
            ':now' => time(),
        ]);
        $row = $stmt->fetch();
        if (!$row) {
            return null;
        }
        $decoded = json_decode((string)$row['payload_json'], true);
        return [
            'step' => (string)$row['step'],
            'payload' => is_array($decoded) ? $decoded : [],
        ];
    }

    public function clearSession(string $chatId): void
    {
        $stmt = $this->pdo->prepare('DELETE FROM `tg_bot_session` WHERE `chat_id` = :chat_id');
        $stmt->execute([':chat_id' => $chatId]);
    }

    public function purgeExpiredSessions(): void
    {
        $stmt = $this->pdo->prepare('DELETE FROM `tg_bot_session` WHERE `expires_at` <= :now');
        $stmt->execute([':now' => time()]);
    }

    // =========================================================================
    // 1. 机器人分组 CRUD (tg_bot_group)
    // =========================================================================

    public function createGroup(string $name, ?string $remark = null): int
    {
        $cleanName = trim($name);
        if ($cleanName === '') {
            throw new InvalidArgumentException('分组名称不能为空');
        }
        $now = time();
        $stmt = $this->pdo->prepare(
            'INSERT INTO `tg_bot_group` (`name`, `remark`, `created_at`, `updated_at`)
             VALUES (:name, :remark, :created_at, :updated_at)'
        );
        $stmt->execute([
            ':name' => $cleanName,
            ':remark' => $remark !== null && trim($remark) !== '' ? trim($remark) : null,
            ':created_at' => $now,
            ':updated_at' => $now,
        ]);
        return (int)$this->pdo->lastInsertId();
    }

    /** @return array<int, array<string, mixed>> */
    public function listGroups(): array
    {
        return $this->pdo->query(
            'SELECT g.*,
                    (SELECT COUNT(*) FROM `tg_bot` b WHERE b.group_id = g.id) AS bot_count,
                    (SELECT COUNT(*) FROM `tg_chat` c WHERE c.bot_group_id = g.id) AS chat_count
             FROM `tg_bot_group` g
             ORDER BY g.id ASC'
        )->fetchAll();
    }

    /** @return array<string, mixed>|null */
    public function getGroup(int $id): ?array
    {
        $stmt = $this->pdo->prepare('SELECT * FROM `tg_bot_group` WHERE `id` = :id LIMIT 1');
        $stmt->execute([':id' => $id]);
        $row = $stmt->fetch();
        return $row ?: null;
    }

    /** @param array{name?: ?string, remark?: ?string} $data */
    public function updateGroup(int $id, array $data): bool
    {
        $fields = [];
        $params = [':id' => $id, ':updated_at' => time()];

        if (array_key_exists('name', $data) && $data['name'] !== null) {
            $cleanName = trim((string)$data['name']);
            if ($cleanName === '') {
                throw new InvalidArgumentException('分组名称不能为空');
            }
            $fields[] = '`name` = :name';
            $params[':name'] = $cleanName;
        }
        if (array_key_exists('remark', $data)) {
            $fields[] = '`remark` = :remark';
            $params[':remark'] = $data['remark'] !== null ? trim((string)$data['remark']) : null;
        }
        if ($fields === []) {
            return false;
        }
        $fields[] = '`updated_at` = :updated_at';

        $stmt = $this->pdo->prepare('UPDATE `tg_bot_group` SET ' . implode(', ', $fields) . ' WHERE `id` = :id');
        $stmt->execute($params);
        return $stmt->rowCount() > 0;
    }

    /**
     * 删除分组：
     * - $force = false：存在关联 Bot 或 Chat 时拒绝删除
     * - $force = true：先将关联 Bot 与 Chat 迁移到 $migrateToGroupId（若未指定则迁移到 default 分组，目标不能是自身），再删除分组，避免悬空关联
     */
    public function deleteGroup(int $id, bool $force = false, ?int $migrateToGroupId = null): bool
    {
        if ($this->getGroup($id) === null) {
            return false;
        }

        $stmtBot = $this->pdo->prepare('SELECT COUNT(*) FROM `tg_bot` WHERE `group_id` = :id');
        $stmtBot->execute([':id' => $id]);
        $botCnt = (int)$stmtBot->fetchColumn();

        $stmtChat = $this->pdo->prepare('SELECT COUNT(*) FROM `tg_chat` WHERE `bot_group_id` = :id');
        $stmtChat->execute([':id' => $id]);
        $chatCnt = (int)$stmtChat->fetchColumn();

        if (!$force) {
            if ($botCnt > 0 || $chatCnt > 0) {
                throw new RuntimeException("分组 #{$id} 下仍有关联 Bot({$botCnt}) 或群组({$chatCnt})，请先迁移或传 force=true");
            }
            $stmt = $this->pdo->prepare('DELETE FROM `tg_bot_group` WHERE `id` = :id');
            $stmt->execute([':id' => $id]);
            return $stmt->rowCount() > 0;
        }

        $targetGroupId = $migrateToGroupId;
        if ($targetGroupId === null && ($botCnt > 0 || $chatCnt > 0)) {
            $stmtDefault = $this->pdo->prepare(
                'SELECT `id` FROM `tg_bot_group` WHERE `id` != :id AND `name` = :name ORDER BY `id` ASC LIMIT 1'
            );
            $stmtDefault->execute([':id' => $id, ':name' => 'default']);
            $found = $stmtDefault->fetchColumn();
            if ($found !== false) {
                $targetGroupId = (int)$found;
            } else {
                $stmtOther = $this->pdo->prepare('SELECT `id` FROM `tg_bot_group` WHERE `id` != :id ORDER BY `id` ASC LIMIT 1');
                $stmtOther->execute([':id' => $id]);
                $otherId = $stmtOther->fetchColumn();
                if ($otherId !== false) {
                    $targetGroupId = (int)$otherId;
                } else {
                    $now = time();
                    $ins = $this->pdo->prepare(
                        'INSERT INTO `tg_bot_group` (`name`, `remark`, `created_at`, `updated_at`) VALUES (:name, :remark, :now, :now)'
                    );
                    $ins->execute([
                        ':name' => 'default',
                        ':remark' => '自动创建的默认迁移分组',
                        ':now' => $now,
                    ]);
                    $targetGroupId = (int)$this->pdo->lastInsertId();
                }
            }
        }

        if ($targetGroupId !== null) {
            if ($targetGroupId === $id || $this->getGroup($targetGroupId) === null) {
                throw new InvalidArgumentException("迁移目标分组 #{$targetGroupId} 无效");
            }
        }

        $this->pdo->beginTransaction();
        try {
            if ($targetGroupId !== null) {
                $now = time();
                $updBot = $this->pdo->prepare(
                    'UPDATE `tg_bot` SET `group_id` = :target_gid, `updated_at` = :now WHERE `group_id` = :src_gid'
                );
                $updBot->execute([':target_gid' => $targetGroupId, ':now' => $now, ':src_gid' => $id]);

                $updChat = $this->pdo->prepare(
                    'UPDATE `tg_chat` SET `bot_group_id` = :target_gid, `updated_at` = :now WHERE `bot_group_id` = :src_gid'
                );
                $updChat->execute([':target_gid' => $targetGroupId, ':now' => $now, ':src_gid' => $id]);
            }

            $del = $this->pdo->prepare('DELETE FROM `tg_bot_group` WHERE `id` = :id');
            $del->execute([':id' => $id]);
            $deleted = $del->rowCount() > 0;

            $this->pdo->commit();
            return $deleted;
        } catch (Throwable $e) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
            throw $e;
        }
    }

    // =========================================================================
    // 2. 机器人配置 CRUD (tg_bot)
    // =========================================================================

    public function createBot(
        int $groupId,
        string $botName,
        string $botToken,
        ?string $botUsername = null,
        int $status = 1
    ): int {
        if ($this->getGroup($groupId) === null) {
            throw new InvalidArgumentException("机器人分组 #{$groupId} 不存在");
        }
        $cleanName = trim($botName);
        $cleanToken = trim($botToken);
        if ($cleanName === '' || $cleanToken === '') {
            throw new InvalidArgumentException('bot_name 和 bot_token 不能为空');
        }

        $now = time();
        $username = $botUsername !== null ? ltrim(trim($botUsername), '@') : null;
        $username = ($username !== null && $username !== '') ? '@' . $username : null;

        $stmt = $this->pdo->prepare(
            'INSERT INTO `tg_bot`
                (`group_id`, `bot_name`, `bot_username`, `bot_token`, `status`, `cooldown_until`, `last_used_at`, `last_error`, `created_at`, `updated_at`)
             VALUES
                (:group_id, :bot_name, :bot_username, :bot_token, :status, 0, 0, NULL, :created_at, :updated_at)'
        );
        $stmt->execute([
            ':group_id' => $groupId,
            ':bot_name' => $cleanName,
            ':bot_username' => $username,
            ':bot_token' => $cleanToken,
            ':status' => $status === 1 ? 1 : 0,
            ':created_at' => $now,
            ':updated_at' => $now,
        ]);
        return (int)$this->pdo->lastInsertId();
    }

    /**
     * 默认对 bot_token 做脱敏处理；仅在明确需要明文发送/维护时传 $includeSensitive = true
     *
     * @return array<int, array<string, mixed>>
     */
    public function listBots(?int $groupId = null, bool $includeSensitive = false): array
    {
        if ($groupId !== null) {
            $stmt = $this->pdo->prepare(
                'SELECT b.*, g.name AS group_name
                 FROM `tg_bot` b
                 LEFT JOIN `tg_bot_group` g ON g.id = b.group_id
                 WHERE b.group_id = :group_id
                 ORDER BY b.id ASC'
            );
            $stmt->execute([':group_id' => $groupId]);
            $rows = $stmt->fetchAll();
        } else {
            $rows = $this->pdo->query(
                'SELECT b.*, g.name AS group_name
                 FROM `tg_bot` b
                 LEFT JOIN `tg_bot_group` g ON g.id = b.group_id
                 ORDER BY b.group_id ASC, b.id ASC'
            )->fetchAll();
        }

        if ($includeSensitive) {
            return $rows;
        }
        return array_map(static function (array $row): array {
            $row['bot_token_masked'] = self::maskToken((string)($row['bot_token'] ?? ''));
            unset($row['bot_token']);
            return $row;
        }, $rows);
    }

    /** @return array<string, mixed>|null */
    public function getBot(int $id, bool $includeSensitive = false): ?array
    {
        $stmt = $this->pdo->prepare('SELECT * FROM `tg_bot` WHERE `id` = :id LIMIT 1');
        $stmt->execute([':id' => $id]);
        $row = $stmt->fetch();
        if (!$row) {
            return null;
        }
        if ($includeSensitive) {
            return $row;
        }
        $row['bot_token_masked'] = self::maskToken((string)($row['bot_token'] ?? ''));
        unset($row['bot_token']);
        return $row;
    }

    /**
     * @param array{
     *   group_id?: int,
     *   bot_name?: string,
     *   bot_username?: ?string,
     *   bot_token?: string,
     *   status?: int,
     *   cooldown_until?: int,
     *   clear_error?: bool
     * } $data
     */
    public function updateBot(int $id, array $data): bool
    {
        $fields = [];
        $params = [':id' => $id, ':updated_at' => time()];

        if (isset($data['group_id'])) {
            $gid = (int)$data['group_id'];
            if ($this->getGroup($gid) === null) {
                throw new InvalidArgumentException("目标分组 #{$gid} 不存在");
            }
            $fields[] = '`group_id` = :group_id';
            $params[':group_id'] = $gid;
        }
        if (array_key_exists('bot_name', $data)) {
            $cleanName = trim((string)$data['bot_name']);
            if ($cleanName === '') {
                throw new InvalidArgumentException('bot_name 不能为空');
            }
            $fields[] = '`bot_name` = :bot_name';
            $params[':bot_name'] = $cleanName;
        }
        if (array_key_exists('bot_username', $data)) {
            $u = $data['bot_username'] !== null ? ltrim(trim((string)$data['bot_username']), '@') : '';
            $fields[] = '`bot_username` = :bot_username';
            $params[':bot_username'] = $u !== '' ? '@' . $u : null;
        }
        if (array_key_exists('bot_token', $data)) {
            $cleanToken = trim((string)$data['bot_token']);
            if ($cleanToken === '') {
                throw new InvalidArgumentException('bot_token 不能为空');
            }
            $fields[] = '`bot_token` = :bot_token';
            $params[':bot_token'] = $cleanToken;
        }
        if (isset($data['status'])) {
            $fields[] = '`status` = :status';
            $params[':status'] = ((int)$data['status'] === 1) ? 1 : 0;
        }
        if (isset($data['cooldown_until'])) {
            $fields[] = '`cooldown_until` = :cooldown_until';
            $params[':cooldown_until'] = max(0, (int)$data['cooldown_until']);
        }
        if (!empty($data['clear_error'])) {
            $fields[] = '`last_error` = NULL';
        }

        if ($fields === []) {
            return false;
        }
        $fields[] = '`updated_at` = :updated_at';

        $stmt = $this->pdo->prepare('UPDATE `tg_bot` SET ' . implode(', ', $fields) . ' WHERE `id` = :id');
        $stmt->execute($params);
        return $stmt->rowCount() > 0;
    }

    public function deleteBot(int $id): bool
    {
        $stmt = $this->pdo->prepare('DELETE FROM `tg_bot` WHERE `id` = :id');
        $stmt->execute([':id' => $id]);
        return $stmt->rowCount() > 0;
    }

    // =========================================================================
    // 3. TG 群组 CRUD 与绑定机器人组 (tg_chat)
    // =========================================================================

    public function bindChat(string $chatId, string $chatName, int $botGroupId, int $status = 1): int
    {
        if ($this->getGroup($botGroupId) === null) {
            throw new InvalidArgumentException("机器人分组 #{$botGroupId} 不存在");
        }
        $cleanChatId = trim($chatId);
        $cleanName = trim($chatName);
        if ($cleanChatId === '' || $cleanName === '') {
            throw new InvalidArgumentException('chat_id 和 chat_name 不能为空');
        }

        $now = time();
        $st = $status === 1 ? 1 : 0;

        $stmt = $this->pdo->prepare(
            'INSERT INTO `tg_chat` (`chat_id`, `chat_name`, `bot_group_id`, `status`, `created_at`, `updated_at`)
             VALUES (:chat_id, :chat_name, :bot_group_id, :status, :now, :now)
             ON CONFLICT(`chat_id`) DO UPDATE SET
                `chat_name` = excluded.`chat_name`,
                `bot_group_id` = excluded.`bot_group_id`,
                `status` = excluded.`status`,
                `updated_at` = excluded.`updated_at`'
        );
        $stmt->execute([
            ':chat_id' => $cleanChatId,
            ':chat_name' => $cleanName,
            ':bot_group_id' => $botGroupId,
            ':status' => $st,
            ':now' => $now,
        ]);

        $row = $this->getChatByChatId($cleanChatId);
        return (int)($row['id'] ?? 0);
    }

    /** @return array<int, array<string, mixed>> */
    public function listChats(?int $botGroupId = null): array
    {
        if ($botGroupId !== null) {
            $stmt = $this->pdo->prepare(
                'SELECT c.*, g.name AS bot_group_name
                 FROM `tg_chat` c
                 LEFT JOIN `tg_bot_group` g ON g.id = c.bot_group_id
                 WHERE c.bot_group_id = :gid
                 ORDER BY c.id ASC'
            );
            $stmt->execute([':gid' => $botGroupId]);
            return $stmt->fetchAll();
        }

        return $this->pdo->query(
            'SELECT c.*, g.name AS bot_group_name
             FROM `tg_chat` c
             LEFT JOIN `tg_bot_group` g ON g.id = c.bot_group_id
             ORDER BY c.id ASC'
        )->fetchAll();
    }

    /** @return array<string, mixed>|null */
    public function getChatByChatId(string $chatId): ?array
    {
        $stmt = $this->pdo->prepare('SELECT * FROM `tg_chat` WHERE `chat_id` = :chat_id LIMIT 1');
        $stmt->execute([':chat_id' => trim($chatId)]);
        $row = $stmt->fetch();
        return $row ?: null;
    }

    /**
     * @param array{chat_name?: string, bot_group_id?: int, status?: int} $data
     */
    public function updateChat(int $id, array $data): bool
    {
        $fields = [];
        $params = [':id' => $id, ':updated_at' => time()];

        if (array_key_exists('chat_name', $data)) {
            $cleanName = trim((string)$data['chat_name']);
            if ($cleanName === '') {
                throw new InvalidArgumentException('chat_name 不能为空');
            }
            $fields[] = '`chat_name` = :chat_name';
            $params[':chat_name'] = $cleanName;
        }
        if (isset($data['bot_group_id'])) {
            $gid = (int)$data['bot_group_id'];
            if ($this->getGroup($gid) === null) {
                throw new InvalidArgumentException("机器人分组 #{$gid} 不存在");
            }
            $fields[] = '`bot_group_id` = :bot_group_id';
            $params[':bot_group_id'] = $gid;
        }
        if (isset($data['status'])) {
            $fields[] = '`status` = :status';
            $params[':status'] = ((int)$data['status'] === 1) ? 1 : 0;
        }

        if ($fields === []) {
            return false;
        }
        $fields[] = '`updated_at` = :updated_at';

        $stmt = $this->pdo->prepare('UPDATE `tg_chat` SET ' . implode(', ', $fields) . ' WHERE `id` = :id');
        $stmt->execute($params);
        return $stmt->rowCount() > 0;
    }

    public function deleteChat(int $id): bool
    {
        $stmt = $this->pdo->prepare('DELETE FROM `tg_chat` WHERE `id` = :id');
        $stmt->execute([':id' => $id]);
        return $stmt->rowCount() > 0;
    }

    // =========================================================================
    // 4. 消息发送 + 限流退避与并发竞态防护
    // =========================================================================

    /**
     * 原子化挑选并占用一个当前未冷却、状态启用的 Bot（排除本轮已尝试过的 Bot）
     *
     * @param array<int, bool> $triedBotIds
     * @param array<int, bool> $ambiguousBotIds
     * @return array<string, mixed>|null
     */
    private function claimNextAvailableBot(int $botGroupId, array $triedBotIds, array $ambiguousBotIds = []): ?array
    {
        $this->pdo->exec('BEGIN IMMEDIATE;');
        try {
            $now = time();
            $sql = 'SELECT * FROM `tg_bot`
                    WHERE `group_id` = :group_id
                      AND `status` = 1
                      AND `cooldown_until` < :now';
            $params = [
                ':group_id' => $botGroupId,
                ':now' => $now,
            ];

            if ($triedBotIds !== []) {
                $placeholders = [];
                foreach (array_keys($triedBotIds) as $idx => $triedId) {
                    $key = ':tried_' . $idx;
                    $placeholders[] = $key;
                    $params[$key] = (int)$triedId;
                }
                $sql .= ' AND `id` NOT IN (' . implode(', ', $placeholders) . ')';
            }
            if ($ambiguousBotIds !== []) {
                $placeholders = [];
                foreach (array_keys($ambiguousBotIds) as $idx => $ambiguousId) {
                    $key = ':ambiguous_' . $idx;
                    $placeholders[] = $key;
                    $params[$key] = (int)$ambiguousId;
                }
                $sql .= ' AND `id` NOT IN (' . implode(', ', $placeholders) . ')';
            }

            $sql .= ' ORDER BY `last_used_at` ASC, `id` ASC LIMIT 1';

            $stmtBot = $this->pdo->prepare($sql);
            $stmtBot->execute($params);
            $bot = $stmtBot->fetch();

            if (!$bot) {
                $this->pdo->exec('COMMIT;');
                return null;
            }

            $stmtUsed = $this->pdo->prepare(
                'UPDATE `tg_bot` SET `last_used_at` = :now, `updated_at` = :now WHERE `id` = :id'
            );
            $stmtUsed->execute([
                ':now' => $now,
                ':id' => (int)$bot['id'],
            ]);

            $this->pdo->exec('COMMIT;');
            return $bot;
        } catch (Throwable $e) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->exec('ROLLBACK;');
            }
            throw $e;
        }
    }

    /**
     * @param array{parse_mode?: string, disable_web_page_preview?: bool} $options
     * @return array<string, mixed>
     */
    public function sendAlert(string $chatId, string $text, array $options = []): array
    {
        $cleanChatId = trim($chatId);
        if ($cleanChatId === '' || trim($text) === '') {
            throw new InvalidArgumentException('chat_id 和 text 不能为空');
        }
        $textLength = function_exists('mb_strlen') ? mb_strlen($text) : strlen($text);
        if ($textLength > 4096) {
            throw new InvalidArgumentException('text 长度不能超过 Telegram 限制的 4096 字符');
        }

        $stmtGroup = $this->pdo->prepare(
            'SELECT `bot_group_id` FROM `tg_chat` WHERE `chat_id` = :chat_id AND `status` = 1 LIMIT 1'
        );
        $stmtGroup->execute([':chat_id' => $cleanChatId]);
        $chatRow = $stmtGroup->fetch();

        if (!$chatRow) {
            return [
                'ok' => false,
                'chat_id' => $cleanChatId,
                'attempts' => 0,
                'reason' => 'chat_not_found_or_disabled',
            ];
        }

        $botGroupId = (int)$chatRow['bot_group_id'];
        $attempts = 0;
        $lastFailureReason = 'no_available_bot';
        $triedBotIds = [];
        $ambiguousBotIds = [];
        $pendingSleepSeconds = 0;

        while ($attempts < $this->maxSendRetries) {
            if ($pendingSleepSeconds > 0 && $this->respectRetryAfterSleep) {
                $sleepSec = min($this->maxSleepSeconds, $pendingSleepSeconds);
                $pendingSleepSeconds = 0;
                if ($sleepSec > 0) {
                    sleep($sleepSec);
                    // 冷却时间流逝后允许重新评估 Bot
                    $triedBotIds = [];
                }
            }

            $attempts++;
            $bot = $this->claimNextAvailableBot($botGroupId, $triedBotIds, $ambiguousBotIds);

            if (!$bot) {
                // 如果本轮尚未尝试任何 Bot，仍需等待最短冷却时间，而不是直接 fallback。
                if ($this->respectRetryAfterSleep && $triedBotIds === []) {
                    $sql = 'SELECT MIN(`cooldown_until`) FROM `tg_bot`
                            WHERE `group_id` = :group_id AND `status` = 1 AND `cooldown_until` > :now';
                    $params = [':group_id' => $botGroupId, ':now' => time()];
                    if ($ambiguousBotIds !== []) {
                        $placeholders = [];
                        foreach (array_keys($ambiguousBotIds) as $idx => $ambiguousId) {
                            $key = ':ambiguous_' . $idx;
                            $placeholders[] = $key;
                            $params[$key] = (int)$ambiguousId;
                        }
                        $sql .= ' AND `id` NOT IN (' . implode(', ', $placeholders) . ')';
                    }
                    $minCdStmt = $this->pdo->prepare($sql);
                    $minCdStmt->execute($params);
                    $minCd = $minCdStmt->fetchColumn();
                    if ($minCd !== false && $minCd !== null) {
                        $wait = max(1, (int)$minCd - time());
                        sleep(min($this->maxSleepSeconds, $wait));
                        $attempts--;
                        continue;
                    }
                }

                // 若还有本轮未重试过的冷却 Bot 且开启了退避等待，可等待最短冷却时间后再试一次
                if ($this->respectRetryAfterSleep && $triedBotIds !== []) {
                    $sql = 'SELECT MIN(`cooldown_until`) FROM `tg_bot`
                            WHERE `group_id` = :group_id AND `status` = 1 AND `cooldown_until` > :now';
                    $params = [':group_id' => $botGroupId, ':now' => time()];
                    if ($ambiguousBotIds !== []) {
                        $placeholders = [];
                        foreach (array_keys($ambiguousBotIds) as $idx => $ambiguousId) {
                            $key = ':ambiguous_' . $idx;
                            $placeholders[] = $key;
                            $params[$key] = (int)$ambiguousId;
                        }
                        $sql .= ' AND `id` NOT IN (' . implode(', ', $placeholders) . ')';
                    }
                    $minCdStmt = $this->pdo->prepare($sql);
                    $minCdStmt->execute($params);
                    $minCd = $minCdStmt->fetchColumn();
                    if ($minCd !== false && $minCd !== null) {
                        $wait = max(1, (int)$minCd - time());
                        $sleepSec = min($this->maxSleepSeconds, $wait);
                        sleep($sleepSec);
                        $triedBotIds = [];
                        $attempts--;
                        continue;
                    }
                }

                $this->triggerFallback($cleanChatId, $botGroupId, $text, $lastFailureReason);
                return [
                    'ok' => false,
                    'chat_id' => $cleanChatId,
                    'bot_group_id' => $botGroupId,
                    'attempts' => $attempts - 1,
                    'reason' => $lastFailureReason,
                ];
            }

            $botId = (int)$bot['id'];
            $botName = (string)$bot['bot_name'];
            $botToken = (string)$bot['bot_token'];
            $triedBotIds[$botId] = true;

            $apiResult = $this->callTelegramSendMessage($botToken, $cleanChatId, $text, $options);

            if ($apiResult['ok']) {
                return [
                    'ok' => true,
                    'chat_id' => $cleanChatId,
                    'bot_group_id' => $botGroupId,
                    'bot_id' => $botId,
                    'bot_name' => $botName,
                    'attempts' => $attempts,
                    'tg_response' => $apiResult['body'],
                ];
            }

            if (!empty($apiResult['ambiguous'])) {
                $reason = 'ambiguous_send_result: ' . $apiResult['error'];
                $ambiguousBotIds[$botId] = true;
                $retryAfter = $apiResult['retry_after'] > 0
                    ? $apiResult['retry_after']
                    : $this->defaultRetryAfter;
                $stmtFail = $this->pdo->prepare(
                    'UPDATE `tg_bot`
                     SET `cooldown_until` = :cooldown_until,
                         `last_error` = :last_error,
                         `updated_at` = :updated_at
                     WHERE `id` = :id'
                );
                $stmtFail->execute([
                    ':cooldown_until' => time() + $retryAfter,
                    ':last_error' => function_exists('mb_substr') ? mb_substr($reason, 0, 250) : substr($reason, 0, 250),
                    ':updated_at' => time(),
                    ':id' => $botId,
                ]);
                $lastFailureReason = $reason;
                continue;
            }

            $retryAfter = $apiResult['retry_after'] > 0 ? $apiResult['retry_after'] : $this->defaultRetryAfter;
            $cooldownUntil = time() + $retryAfter;
            $errMsg = function_exists('mb_substr')
                ? mb_substr($apiResult['error'], 0, 250)
                : substr($apiResult['error'], 0, 250);
            $lastFailureReason = $errMsg;

            $stmtFail = $this->pdo->prepare(
                'UPDATE `tg_bot`
                 SET `cooldown_until` = :cooldown_until,
                     `last_error` = :last_error,
                     `updated_at` = :updated_at
                 WHERE `id` = :id'
            );
            $stmtFail->execute([
                ':cooldown_until' => $cooldownUntil,
                ':last_error' => $errMsg,
                ':updated_at' => time(),
                ':id' => $botId,
            ]);

            if ($apiResult['retry_after'] > 0 && $this->respectRetryAfterSleep) {
                $pendingSleepSeconds = $apiResult['retry_after'];
            }
        }

        $this->triggerFallback($cleanChatId, $botGroupId, $text, 'max_retries_exceeded: ' . $lastFailureReason);
        return [
            'ok' => false,
            'chat_id' => $cleanChatId,
            'bot_group_id' => $botGroupId,
            'attempts' => $attempts,
            'reason' => 'max_retries_exceeded: ' . $lastFailureReason,
        ];
    }

    private function triggerFallback(string $chatId, int $botGroupId, string $text, string $reason): void
    {
        if ($this->fallbackHandler !== null) {
            try {
                ($this->fallbackHandler)([
                    'chat_id' => $chatId,
                    'bot_group_id' => $botGroupId,
                    'text' => $text,
                    'reason' => $reason,
                    'timestamp' => time(),
                ]);
            } catch (Throwable $fallbackError) {
                fwrite(STDERR, '[FALLBACK_ERROR] ' . $fallbackError->getMessage() . PHP_EOL);
            }
        }
    }

    /**
     * @param array{parse_mode?: string, disable_web_page_preview?: bool} $options
     * @return array{ok: bool, http_code: int, retry_after: int, ambiguous: bool, error: string, body: array<string, mixed>}
     */
    protected function callTelegramSendMessage(string $token, string $chatId, string $text, array $options = []): array
    {
        $url = 'https://api.telegram.org/bot' . $token . '/sendMessage';
        $payload = [
            'chat_id' => $chatId,
            'text' => $text,
        ];
        if (!empty($options['parse_mode'])) {
            $payload['parse_mode'] = (string)$options['parse_mode'];
        }
        if (isset($options['disable_web_page_preview'])) {
            $payload['disable_web_page_preview'] = (bool)$options['disable_web_page_preview'];
        }

        $postFields = json_encode($payload, JSON_UNESCAPED_UNICODE);
        if (!is_string($postFields)) {
            throw new RuntimeException('消息内容无法编码为有效 UTF-8 JSON');
        }
        $ch = curl_init($url);
        if ($ch === false) {
            throw new RuntimeException('无法初始化 Telegram 发送请求');
        }
        curl_setopt_array($ch, [
            CURLOPT_POST => true,
            CURLOPT_POSTFIELDS => $postFields,
            CURLOPT_HTTPHEADER => ['Content-Type: application/json'],
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_TIMEOUT => 10,
            CURLOPT_CONNECTTIMEOUT => 5,
            CURLOPT_NOSIGNAL => true,
        ]);

        $raw = curl_exec($ch);
        $curlErrno = curl_errno($ch);
        $curlError = curl_error($ch);
        $httpCode = (int)curl_getinfo($ch, CURLINFO_HTTP_CODE);
        curl_close($ch);

        if ($curlErrno !== 0 || $raw === false) {
            $ambiguous = in_array($curlErrno, [
                defined('CURLE_OPERATION_TIMEDOUT') ? CURLE_OPERATION_TIMEDOUT : -1,
                defined('CURLE_PARTIAL_FILE') ? CURLE_PARTIAL_FILE : -1,
                defined('CURLE_RECV_ERROR') ? CURLE_RECV_ERROR : -1,
                defined('CURLE_SEND_ERROR') ? CURLE_SEND_ERROR : -1,
            ], true);
            return [
                'ok' => false,
                'http_code' => $httpCode,
                'retry_after' => 0,
                'ambiguous' => $ambiguous,
                'error' => "cURL(#{$curlErrno}): {$curlError}",
                'body' => [],
            ];
        }

        $decoded = json_decode((string)$raw, true);
        $body = is_array($decoded) ? $decoded : ['raw' => (string)$raw];

        $retryAfter = 0;
        if (isset($body['parameters']['retry_after']) && is_numeric($body['parameters']['retry_after'])) {
            $retryAfter = (int)$body['parameters']['retry_after'];
        }

        if ($httpCode === 200 && !empty($body['ok'])) {
            return [
                'ok' => true,
                'http_code' => $httpCode,
                'retry_after' => 0,
                'ambiguous' => false,
                'error' => '',
                'body' => $body,
            ];
        }

        $desc = (string)($body['description'] ?? 'Unknown Telegram error');
        return [
            'ok' => false,
            'http_code' => $httpCode,
            'retry_after' => $retryAfter,
            'ambiguous' => false,
            'error' => "HTTP {$httpCode}: {$desc}",
            'body' => $body,
        ];
    }

    /**
     * 拉取 Telegram getUpdates 长轮询批次（仅接收 message，忽略 edited_message）
     *
     * @return array<int, array<string, mixed>>
     */
    protected function callTelegramGetUpdates(string $token, int $offset, int $timeout): array
    {
        $query = http_build_query([
            'offset' => $offset,
            'timeout' => $timeout,
            'allowed_updates' => json_encode(['message'], JSON_UNESCAPED_UNICODE),
        ]);
        $url = 'https://api.telegram.org/bot' . $token . '/getUpdates?' . $query;

        $ch = curl_init($url);
        if ($ch === false) {
            throw new RuntimeException('无法初始化 Telegram getUpdates 请求');
        }
        curl_setopt_array($ch, [
            CURLOPT_HTTPGET => true,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_TIMEOUT => $timeout + 5,
            CURLOPT_CONNECTTIMEOUT => 10,
            CURLOPT_NOSIGNAL => true,
        ]);

        $raw = curl_exec($ch);
        $curlErrno = curl_errno($ch);
        $curlError = curl_error($ch);
        $httpCode = (int)curl_getinfo($ch, CURLINFO_HTTP_CODE);
        curl_close($ch);

        if ($curlErrno !== 0 || $raw === false) {
            throw new RuntimeException("getUpdates cURL(#{$curlErrno}): {$curlError}");
        }

        $decoded = json_decode((string)$raw, true);
        if (!is_array($decoded) || $httpCode !== 200 || empty($decoded['ok']) || !is_array($decoded['result'] ?? null)) {
            $desc = (string)($decoded['description'] ?? ('HTTP ' . $httpCode));
            throw new RuntimeException("getUpdates 响应异常: {$desc}");
        }

        /** @var array<int, array<string, mixed>> */
        return $decoded['result'];
    }

    // =========================================================================
    // 5. 常驻长轮询主循环（getUpdates）
    // =========================================================================

    public function runLongPolling(?callable $logger = null): void
    {
        if ($this->controllerBotToken === null) {
            throw new RuntimeException('未配置 controller_bot_token（TG_CONTROLLER_BOT_TOKEN），无法启动 getUpdates 长轮询');
        }

        $log = $logger ?? static function (string $msg): void {
            fwrite(STDOUT, '[' . date('Y-m-d H:i:s') . '] ' . $msg . PHP_EOL);
        };

        $lockPath = $this->dbPath . '.poll.lock';
        $lockHandle = @fopen($lockPath, 'c');
        if ($lockHandle === false) {
            throw new RuntimeException("无法创建轮询进程锁文件: {$lockPath}");
        }
        if (!flock($lockHandle, LOCK_EX | LOCK_NB)) {
            fclose($lockHandle);
            throw new RuntimeException("轮询进程已在运行（锁文件: {$lockPath}）");
        }
        if (PHP_OS_FAMILY !== 'Windows') {
            @chmod($lockPath, 0600);
        }

        if (function_exists('pcntl_async_signals') && function_exists('pcntl_signal')) {
            pcntl_async_signals(true);
            $stopHandler = function (): void {
                $this->shouldStop = true;
            };
            pcntl_signal(SIGTERM, $stopHandler);
            pcntl_signal(SIGINT, $stopHandler);
        }

        $offset = (int)($this->getState('last_update_id', '0') ?? '0');
        $log("长轮询已启动，当前 offset={$offset}，timeout={$this->pollTimeout}s，管理员白名单数=" . count($this->adminChatIds));

        while (!$this->shouldStop) {
            try {
                $updates = $this->callTelegramGetUpdates($this->controllerBotToken, $offset, $this->pollTimeout);

                foreach ($updates as $update) {
                    if ($this->shouldStop) {
                        break;
                    }
                    $updateId = (int)($update['update_id'] ?? 0);

                    try {
                        $reply = $this->handleTelegramUpdate($update);
                        if (is_string($reply) && $reply !== '') {
                            $chatId = $this->extractUpdateChatId($update);
                            if ($chatId !== null) {
                                $this->callTelegramSendMessage($this->controllerBotToken, $chatId, $reply);
                            }
                        }
                    } catch (Throwable $itemErr) {
                        $log("[WARN] 处理 update_id={$updateId} 异常: " . $itemErr->getMessage());
                    } finally {
                        if ($updateId > 0) {
                            $nextOffset = $updateId + 1;
                            $this->setState('last_update_id', (string)$nextOffset);
                            $offset = $nextOffset;
                        }
                    }
                }

                $this->purgeExpiredSessions();
            } catch (Throwable $e) {
                $log('[ERROR] ' . $e->getMessage() . '，3秒后重试...');
                for ($i = 0; $i < 3 && !$this->shouldStop; $i++) {
                    sleep(1);
                }
            }
        }

        $log("收到停止信号，长轮询进程已安全退出（最终 offset={$offset}）");
        if (is_resource($lockHandle)) {
            flock($lockHandle, LOCK_UN);
            fclose($lockHandle);
        }
    }

    private function extractUpdateChatId(array $update): ?string
    {
        if (!isset($update['message']) || !is_array($update['message']) || !isset($update['message']['chat']['id'])) {
            return null;
        }
        return (string)$update['message']['chat']['id'];
    }

    // =========================================================================
    // 6. TG 指令与多步上下文交互
    // =========================================================================

    /**
     * 仅处理 message（忽略 edited_message），严格校验 admin_chat_ids
     *
     * @param array<string, mixed> $update
     */
    public function handleTelegramUpdate(array $update): ?string
    {
        if (isset($update['edited_message']) && !isset($update['message'])) {
            return null;
        }

        $message = $update['message'] ?? null;
        if (!is_array($message) || !isset($message['text'])) {
            return null;
        }

        $chatId = (string)($message['chat']['id'] ?? '');
        $senderId = isset($message['from']['id']) ? (string)$message['from']['id'] : $chatId;
        $text = trim((string)$message['text']);
        if ($chatId === '' || $text === '') {
            return null;
        }

        // admin_chat_ids 为空时默认所有动作都不放行
        if (!$this->isAdmin($chatId) && !$this->isAdmin($senderId)) {
            return '无权限操作：未配置管理员白名单或当前用户/聊天不在管理员白名单内';
        }

        $lower = strtolower($text);
        if ($lower === '/cancel' || $lower === '取消') {
            $this->clearSession($chatId);
            return '已取消当前操作并清除会话上下文';
        }

        if (!str_starts_with($text, '/')) {
            $session = $this->getSession($chatId);
            if ($session !== null) {
                return $this->continueSession($chatId, $text, $session);
            }
            return null;
        }

        $this->clearSession($chatId);

        $parts = preg_split('/\s+/', $text) ?: [];
        $cmd = strtolower((string)($parts[0] ?? ''));
        if (str_contains($cmd, '@')) {
            $cmd = explode('@', $cmd, 2)[0];
        }

        try {
            return match ($cmd) {
                '/start', '/help' => $this->helpText(),
                '/status' => TgAlertService::getServerStatusText(),
                '/myid' => "当前 chat_id: {$chatId}，from.id: {$senderId}",
                '/group_add' => $this->cmdGroupAdd($parts),
                '/group_list' => $this->cmdGroupList(),
                '/group_update' => $this->cmdGroupUpdate($parts),
                '/group_del' => $this->cmdGroupDel($parts),
                '/bot_add' => count($parts) >= 4
                    ? $this->cmdBotAdd($parts)
                    : $this->startBotAddSession($chatId),
                '/bot_list' => $this->cmdBotList($parts),
                '/bot_status' => $this->cmdBotStatus($parts),
                '/bot_del' => $this->cmdBotDel($parts),
                '/chat_bind' => count($parts) >= 4
                    ? $this->cmdChatBind($parts)
                    : $this->startChatBindSession($chatId),
                '/chat_list' => $this->cmdChatList($parts),
                '/chat_del' => $this->cmdChatDel($parts),
                '/send' => $this->cmdSend($text, $parts),
                default => "未知指令: {$cmd}，发送 /help 查看可用指令",
            };
        } catch (Throwable $e) {
            return '执行失败: ' . $e->getMessage();
        }
    }

    /** @param array{step: string, payload: array<string, mixed>} $session */
    private function continueSession(string $chatId, string $input, array $session): string
    {
        $step = $session['step'];
        $payload = $session['payload'];

        try {
            if ($step === 'bot_add_group_id') {
                if (!ctype_digit(trim($input))) {
                    return '请输入有效的数字分组 ID，或发送 /cancel 取消';
                }
                $gid = (int)trim($input);
                if ($this->getGroup($gid) === null) {
                    return "分组 #{$gid} 不存在，请重新输入分组 ID，或发送 /cancel 取消";
                }
                $payload['group_id'] = $gid;
                $this->saveSession($chatId, 'bot_add_name', $payload);
                return '请输入机器人显示名称（如 告警Bot01）：';
            }

            if ($step === 'bot_add_name') {
                $name = trim($input);
                if ($name === '') {
                    return '机器人名称不能为空，请重新输入：';
                }
                $payload['bot_name'] = $name;
                $this->saveSession($chatId, 'bot_add_token', $payload);
                return '请输入机器人 Bot Token：';
            }

            if ($step === 'bot_add_token') {
                $token = trim($input);
                if ($token === '') {
                    return 'Token 不能为空，请重新输入：';
                }
                $payload['bot_token'] = $token;
                $this->saveSession($chatId, 'bot_add_username', $payload);
                return '请输入机器人 @用户名（可选，无则发送 - 跳过）：';
            }

            if ($step === 'bot_add_username') {
                $u = trim($input);
                $username = ($u === '' || $u === '-') ? null : $u;
                $id = $this->createBot(
                    (int)$payload['group_id'],
                    (string)$payload['bot_name'],
                    (string)$payload['bot_token'],
                    $username,
                    1
                );
                $this->clearSession($chatId);
                return "机器人添加成功！ID={$id}，分组=#{$payload['group_id']}，名称={$payload['bot_name']}";
            }

            if ($step === 'chat_bind_chat_id') {
                $targetChatId = trim($input);
                if ($targetChatId === '') {
                    return 'Chat ID 不能为空，请重新输入：';
                }
                $payload['target_chat_id'] = $targetChatId;
                $this->saveSession($chatId, 'chat_bind_group_id', $payload);
                return '请输入要绑定的机器人分组 ID：';
            }

            if ($step === 'chat_bind_group_id') {
                if (!ctype_digit(trim($input))) {
                    return '请输入有效的数字分组 ID，或发送 /cancel 取消';
                }
                $gid = (int)trim($input);
                if ($this->getGroup($gid) === null) {
                    return "分组 #{$gid} 不存在，请重新输入分组 ID：";
                }
                $payload['bot_group_id'] = $gid;
                $this->saveSession($chatId, 'chat_bind_name', $payload);
                return '请输入该群组/频道名称：';
            }

            if ($step === 'chat_bind_name') {
                $chatName = trim($input);
                if ($chatName === '') {
                    return '群组名称不能为空，请重新输入：';
                }
                $id = $this->bindChat(
                    (string)$payload['target_chat_id'],
                    $chatName,
                    (int)$payload['bot_group_id'],
                    1
                );
                $this->clearSession($chatId);
                return "群组绑定成功！记录ID={$id}，chat_id={$payload['target_chat_id']} -> 分组=#{$payload['bot_group_id']}";
            }

            $this->clearSession($chatId);
            return '会话状态已重置，请重新发送指令';
        } catch (Throwable $e) {
            $this->clearSession($chatId);
            return '操作失败，已清理上下文: ' . $e->getMessage();
        }
    }

    private function startBotAddSession(string $chatId): string
    {
        $this->saveSession($chatId, 'bot_add_group_id', []);
        return "进入分步添加机器人模式（{$this->sessionTtl}秒内有效，发送 /cancel 取消）\n第一步：请输入所属分组 ID：";
    }

    private function startChatBindSession(string $chatId): string
    {
        $this->saveSession($chatId, 'chat_bind_chat_id', []);
        return "进入分步绑定 TG 群组模式（{$this->sessionTtl}秒内有效，发送 /cancel 取消）\n第一步：请输入目标 TG Chat ID（如 -1001234567890）：";
    }

    private function helpText(): string
    {
        return implode("\n", [
            '【TG 预警管理指令（仅管理员可用）】',
            '/myid - 查看当前 chat_id 与 from.id',
            '/status - 查询服务器资源、PHP-FPM、数据库连接、Unix Socket 及磁盘状态',
            '/group_add <名称> [备注] - 新增分组',
            '/group_list - 查看分组列表',
            '/group_update <分组ID> <新名称> [新备注] - 修改分组',
            '/group_del <分组ID> [force] [迁移分组ID] - 删除分组',
            '/bot_add - 分步引导添加机器人',
            '/bot_add <分组ID> <名称> <Token> [@用户名] - 一键添加机器人',
            '/bot_list [分组ID] - 查看机器人及冷却状态（Token 已脱敏）',
            '/bot_status <BotID> <1|0> - 启用/禁用机器人',
            '/bot_del <BotID> - 删除机器人',
            '/chat_bind - 分步引导绑定群组',
            '/chat_bind <ChatID> <分组ID> <群名称> - 一键绑定群组',
            '/chat_list [分组ID] - 查看已绑定群组',
            '/chat_del <记录ID> - 删除群组绑定',
            '/send <ChatID> <消息内容> - 触发限流轮询发送预警',
            '/cancel - 取消当前多步输入上下文',
        ]);
    }

    /** @param array<int, string> $parts */
    private function cmdGroupAdd(array $parts): string
    {
        if (count($parts) < 2) {
            return '用法: /group_add <名称> [备注]';
        }
        $name = $parts[1];
        $remark = isset($parts[2]) ? implode(' ', array_slice($parts, 2)) : null;
        $id = $this->createGroup($name, $remark);
        return "分组已创建: ID={$id}, name={$name}";
    }

    private function cmdGroupList(): string
    {
        $rows = $this->listGroups();
        if ($rows === []) {
            return '暂无分组';
        }
        $lines = ['【机器人分组】'];
        foreach ($rows as $r) {
            $lines[] = "#{$r['id']} {$r['name']} | Bot:{$r['bot_count']} | 群:{$r['chat_count']}"
                . (!empty($r['remark']) ? " | {$r['remark']}" : '');
        }
        return implode("\n", $lines);
    }

    /** @param array<int, string> $parts */
    private function cmdGroupUpdate(array $parts): string
    {
        if (count($parts) < 3 || !ctype_digit($parts[1])) {
            return '用法: /group_update <分组ID> <新名称> [新备注]';
        }
        $id = (int)$parts[1];
        $newName = $parts[2];
        $remark = isset($parts[3]) ? implode(' ', array_slice($parts, 3)) : null;
        $data = ['name' => $newName];
        if ($remark !== null) {
            $data['remark'] = $remark;
        }
        $ok = $this->updateGroup($id, $data);
        return $ok ? "分组 #{$id} 已更新" : "分组 #{$id} 不存在";
    }

    /** @param array<int, string> $parts */
    private function cmdGroupDel(array $parts): string
    {
        if (!isset($parts[1]) || !ctype_digit($parts[1])) {
            return '用法: /group_del <分组ID> [force] [迁移分组ID]';
        }
        $force = isset($parts[2]) && in_array(strtolower($parts[2]), ['1', 'true', 'force', 'yes'], true);
        $migrateTo = (isset($parts[3]) && ctype_digit($parts[3])) ? (int)$parts[3] : null;
        $ok = $this->deleteGroup((int)$parts[1], $force, $migrateTo);
        return $ok ? "已删除分组 #{$parts[1]}" : "分组 #{$parts[1]} 不存在";
    }

    /** @param array<int, string> $parts */
    private function cmdBotAdd(array $parts): string
    {
        if (!ctype_digit($parts[1])) {
            return '分组ID必须为正整数';
        }
        $id = $this->createBot((int)$parts[1], $parts[2], $parts[3], $parts[4] ?? null, 1);
        return "机器人已添加: ID={$id}, group_id={$parts[1]}, name={$parts[2]}, token=" . self::maskToken($parts[3]);
    }

    /** @param array<int, string> $parts */
    private function cmdBotList(array $parts): string
    {
        $groupId = (isset($parts[1]) && ctype_digit($parts[1])) ? (int)$parts[1] : null;
        $rows = $this->listBots($groupId, false);
        if ($rows === []) {
            return '暂无机器人';
        }
        $now = time();
        $lines = ['【机器人列表】'];
        foreach ($rows as $b) {
            $cd = (int)$b['cooldown_until'] > $now ? ('冷却中(' . ((int)$b['cooldown_until'] - $now) . 's)') : '就绪';
            $st = ((int)$b['status'] === 1) ? '启用' : '禁用';
            $masked = (string)($b['bot_token_masked'] ?? '');
            $lines[] = "#{$b['id']} [组:{$b['group_id']}] {$b['bot_name']} ({$st}, {$cd}) [{$masked}]";
            if (!empty($b['last_error'])) {
                $lines[] = "  └ 错误: {$b['last_error']}";
            }
        }
        return implode("\n", $lines);
    }

    /** @param array<int, string> $parts */
    private function cmdBotStatus(array $parts): string
    {
        if (!isset($parts[1], $parts[2]) || !ctype_digit($parts[1]) || !in_array($parts[2], ['0', '1'], true)) {
            return '用法: /bot_status <BotID> <1|0>';
        }
        $ok = $this->updateBot((int)$parts[1], ['status' => (int)$parts[2]]);
        return $ok ? "Bot #{$parts[1]} 状态已更新为 {$parts[2]}" : "Bot #{$parts[1]} 不存在";
    }

    /** @param array<int, string> $parts */
    private function cmdBotDel(array $parts): string
    {
        if (!isset($parts[1]) || !ctype_digit($parts[1])) {
            return '用法: /bot_del <BotID>';
        }
        $ok = $this->deleteBot((int)$parts[1]);
        return $ok ? "已删除 Bot #{$parts[1]}" : "Bot #{$parts[1]} 不存在";
    }

    /** @param array<int, string> $parts */
    private function cmdChatBind(array $parts): string
    {
        if (!ctype_digit($parts[2])) {
            return '分组ID必须为正整数';
        }
        $chatName = implode(' ', array_slice($parts, 3));
        $id = $this->bindChat($parts[1], $chatName, (int)$parts[2], 1);
        return "群组已绑定: 记录ID={$id}, chat_id={$parts[1]} -> 分组#{$parts[2]}";
    }

    /** @param array<int, string> $parts */
    private function cmdChatList(array $parts): string
    {
        $groupId = (isset($parts[1]) && ctype_digit($parts[1])) ? (int)$parts[1] : null;
        $rows = $this->listChats($groupId);
        if ($rows === []) {
            return '暂无绑定群组';
        }
        $lines = ['【绑定群组】'];
        foreach ($rows as $c) {
            $st = ((int)$c['status'] === 1) ? '启用' : '禁用';
            $lines[] = "#{$c['id']} {$c['chat_name']} ({$c['chat_id']}) -> 组#{$c['bot_group_id']} [{$st}]";
        }
        return implode("\n", $lines);
    }

    /** @param array<int, string> $parts */
    private function cmdChatDel(array $parts): string
    {
        if (!isset($parts[1]) || !ctype_digit($parts[1])) {
            return '用法: /chat_del <记录ID>';
        }
        $ok = $this->deleteChat((int)$parts[1]);
        return $ok ? "已删除群组记录 #{$parts[1]}" : "记录 #{$parts[1]} 不存在";
    }

    /** @param array<int, string> $parts */
    private function cmdSend(string $rawText, array $parts): string
    {
        if (count($parts) < 3) {
            return '用法: /send <ChatID> <消息内容>';
        }
        $targetChatId = $parts[1];
        $pattern = '/^\/\S+\s+' . preg_quote($targetChatId, '/') . '\s+/u';
        $msg = preg_replace($pattern, '', $rawText, 1);
        if (!is_string($msg) || $msg === '') {
            $msg = implode(' ', array_slice($parts, 2));
        }

        $res = $this->sendAlert($targetChatId, $msg);
        if (!empty($res['ok'])) {
            return "发送成功: bot=#{$res['bot_id']}({$res['bot_name']}), 尝试次数={$res['attempts']}";
        }
        return "发送失败: reason={$res['reason']}, 尝试次数={$res['attempts']}";
    }
}

// =========================================================================
// CLI 启动入口（常驻长轮询 poll / 单次发送 send / 状态查看）
// =========================================================================

if (PHP_SAPI === 'cli' && isset($argv[0]) && realpath($argv[0]) === __FILE__) {
    $subCmd = $argv[1] ?? 'default';
    if ($subCmd === 'status') {
        try {
            echo TgAlertService::getServerStatusText() . PHP_EOL;
            exit(0);
        } catch (Throwable $e) {
            fwrite(STDERR, '服务器状态查询失败: ' . $e->getMessage() . PHP_EOL);
            exit(1);
        }
    }

    $service = TgAlertService::make([
        'fallback_handler' => static function (array $ctx): void {
            fwrite(STDERR, '[FALLBACK] ' . json_encode($ctx, JSON_UNESCAPED_UNICODE) . PHP_EOL);
        },
    ]);

    switch ($subCmd) {
        case 'poll':
            $service->runLongPolling();
            break;

        case 'send':
            try {
                $res = $service->sendAlert($argv[2] ?? '', $argv[3] ?? '');
                echo json_encode($res, JSON_UNESCAPED_UNICODE | JSON_PRETTY_PRINT) . PHP_EOL;
                exit(!empty($res['ok']) ? 0 : 1);
            } catch (Throwable $e) {
                fwrite(STDERR, '发送失败: ' . $e->getMessage() . PHP_EOL);
                exit(1);
            }

        case 'offset':
            echo ($service->getState('last_update_id', '0') ?? '0') . PHP_EOL;
            break;

        default:
            echo <<<TXT
用法:
  php bot.php poll                  启动常驻 getUpdates 长轮询进程
  php bot.php send <chat_id> <msg>  发送预警消息
  php bot.php offset                查看当前持久化的 last_update_id
  php bot.php status                查看服务器、PHP-FPM、数据库、Unix Socket 及磁盘状态（Linux）

配置文件:
  编辑 bot.php 同目录的 .env 文件
TXT . PHP_EOL;
            break;
    }
}