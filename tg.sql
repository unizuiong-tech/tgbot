--mysql版本表结构，脚本使用sqlite已嵌入SQL
-- 1. 机器人分组表
CREATE TABLE `tg_bot_group` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `name` varchar(50) NOT NULL COMMENT '分组名称',
  `remark` varchar(255) DEFAULT NULL COMMENT '分组备注/说明',
  `created_at` int unsigned NOT NULL DEFAULT 0 COMMENT '创建时间戳',
  `updated_at` int unsigned NOT NULL DEFAULT 0 COMMENT '更新时间戳',
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='TG机器人分组表';

-- 2. 机器人配置表
CREATE TABLE `tg_bot` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `group_id` bigint unsigned NOT NULL COMMENT '所属分组ID',
  `bot_name` varchar(100) NOT NULL COMMENT '机器人显示名称',
  `bot_username` varchar(100) DEFAULT NULL COMMENT 'TG用户名(如 @MyAlertBot)',
  `bot_token` varchar(255) NOT NULL COMMENT 'TG Bot Token',
  `status` tinyint NOT NULL DEFAULT '1' COMMENT '状态: 1-正常, 0-禁用',
  `cooldown_until` int unsigned NOT NULL DEFAULT 0 COMMENT '冷却/限流解封时间戳(0表示未限流)',
  `last_used_at` int unsigned NOT NULL DEFAULT 0 COMMENT '最后使用时间戳(用于轮询负载均衡)',
  `last_error` varchar(255) DEFAULT NULL COMMENT '最后一次 API 调用异常日志',
  `created_at` int unsigned NOT NULL DEFAULT 0 COMMENT '创建时间戳',
  `updated_at` int unsigned NOT NULL DEFAULT 0 COMMENT '更新时间戳',
  PRIMARY KEY (`id`),
  -- 核心性能索引：快速定位某分组下【启用】且【不在冷却期】的可用机器人
  KEY `idx_group_status_cooldown` (`group_id`, `status`, `cooldown_until`),
  -- 轮询排序辅助索引
  KEY `idx_last_used` (`last_used_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='TG机器人配置表';

-- 3. TG群组管理表
CREATE TABLE `tg_chat` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `chat_id` varchar(100) NOT NULL COMMENT 'TG Chat ID (如 -1001234567890)',
  `chat_name` varchar(100) NOT NULL COMMENT '群组/频道名称',
  `bot_group_id` bigint unsigned NOT NULL COMMENT '绑定的机器人分组ID',
  `status` tinyint NOT NULL DEFAULT '1' COMMENT '状态: 1-启用, 0-禁用',
  `created_at` int unsigned NOT NULL DEFAULT 0 COMMENT '创建时间戳',
  `updated_at` int unsigned NOT NULL DEFAULT 0 COMMENT '更新时间戳',
  PRIMARY KEY (`id`),
  -- 唯一索引：防止重复录入同一个 TG 群组
  UNIQUE KEY `uk_chat_id` (`chat_id`),
  -- 快速查询分组下的绑群情况
  KEY `idx_bot_group_id` (`bot_group_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='TG群组管理表';