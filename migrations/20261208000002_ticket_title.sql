-- +goose Up
-- AutoMigrate 通常先建列。兼容只运行 SQL 迁移的环境。
DROP PROCEDURE IF EXISTS UpgradeTicketTitle;
-- +goose StatementBegin
CREATE PROCEDURE UpgradeTicketTitle()
BEGIN
    DECLARE CONTINUE HANDLER FOR 1060 BEGIN END;

    ALTER TABLE `ticket` ADD COLUMN `title` VARCHAR(255) NOT NULL DEFAULT '' COMMENT '工单自定义标题（为空时按默认规则渲染）';
END;
-- +goose StatementEnd
CALL UpgradeTicketTitle();
DROP PROCEDURE UpgradeTicketTitle;

-- +goose Down
ALTER TABLE `ticket` DROP COLUMN `title`;
