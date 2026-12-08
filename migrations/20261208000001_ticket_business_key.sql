-- +goose Up
-- AutoMigrate 通常先建列和索引。兼容只运行 SQL 迁移的环境。
DROP PROCEDURE IF EXISTS UpgradeTicketBusinessKey;
-- +goose StatementBegin
CREATE PROCEDURE UpgradeTicketBusinessKey()
BEGIN
    DECLARE CONTINUE HANDLER FOR 1060 BEGIN END;
    DECLARE CONTINUE HANDLER FOR 1061 BEGIN END;

    ALTER TABLE `ticket` ADD COLUMN `business_key` VARCHAR(64) NULL;
    ALTER TABLE `ticket` ADD UNIQUE KEY `uk_ticket_business_key` (`tenant_id`, `biz_id`, `business_key`);
    ALTER TABLE `ticket` ADD INDEX `idx_ticket_business_lookup` (`tenant_id`, `biz_id`, `key`);
END;
-- +goose StatementEnd
CALL UpgradeTicketBusinessKey();
DROP PROCEDURE UpgradeTicketBusinessKey;

-- 空单号使用工单 ID。普通历史工单的纯数字单号统一归到自己的 ID，
-- 避免回填时占用其他历史工单的数字单号。
UPDATE `ticket`
SET `key` = CAST(`id` AS CHAR)
WHERE `key` IS NULL OR TRIM(`key`) = ''
   OR (`biz_id` > 0 AND `provide` IN (1, 2) AND `key` REGEXP '^[0-9]+$');

-- 同源重复记录保留最新一张的原单号，其余记录仍可按各自的工单 ID 检索。
UPDATE `ticket` AS t
JOIN (
    SELECT `tenant_id`, `biz_id`, `key`, MAX(`id`) AS `keep_id`
    FROM `ticket`
    WHERE `biz_id` > 0 AND `provide` IN (1, 2)
    GROUP BY `tenant_id`, `biz_id`, `key`
    HAVING COUNT(*) > 1
) AS duplicates
ON t.`tenant_id` = duplicates.`tenant_id` AND t.`biz_id` = duplicates.`biz_id`
AND t.`key` = duplicates.`key` AND t.`id` <> duplicates.`keep_id`
SET t.`key` = CAST(t.`id` AS CHAR)
WHERE t.`provide` IN (1, 2);

UPDATE `ticket`
SET `business_key` = `key`
WHERE `biz_id` > 0 AND `provide` IN (1, 2) AND `business_key` IS NULL;

-- +goose Down
-- 历史单号无法从回填结果恢复，保留回填后的单号。
ALTER TABLE `ticket` DROP INDEX `uk_ticket_business_key`, DROP INDEX `idx_ticket_business_lookup`, DROP COLUMN `business_key`;
