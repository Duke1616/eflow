-- +goose Up
-- 为 template 表引入租户内唯一的业务寻址键 key。
-- 设计动因：外部系统集成长期被迫持有数据库自增 template_id，该值跨环境不稳定（测试/预发/生产各不相同），
-- 集成代码换环境就得改数字。key 让调用方改用自主命名的稳定语义标识寻址模板。
DROP PROCEDURE IF EXISTS UpgradeTemplateKeySafe;

-- +goose StatementBegin
CREATE PROCEDURE UpgradeTemplateKeySafe()
BEGIN
    DECLARE CONTINUE HANDLER FOR 1060 BEGIN END; -- 列已存在时忽略（全新库可能已由 AutoMigrate 先行建出）
    DECLARE CONTINUE HANDLER FOR 1061 BEGIN END; -- 索引已存在时忽略
    DECLARE CONTINUE HANDLER FOR 1146 BEGIN END; -- 表不存在时忽略

    -- 1. 新增可空寻址键列
    -- 刻意不使用 NOT NULL DEFAULT ''：MySQL 唯一索引容忍多个 NULL，但多个空串互为重复值，
    -- 一旦落成空串，所有未启用 key 的存量模板会在索引建立或下一次写入时直接撞 1062。
    ALTER TABLE `template`
        ADD COLUMN `key` VARCHAR(64) NULL COMMENT '租户内唯一的模板业务寻址键，NULL 表示未启用';

    -- 2. 建立租户维度唯一索引
    -- 唯一性口径与全表 tenant_id 隔离保持一致：同一 key 允许出现在不同租户，跨租户不互斥。
    ALTER TABLE `template`
        ADD UNIQUE KEY `uk_template_tenant_key` (`tenant_id`, `key`);
END;
-- +goose StatementEnd

CALL UpgradeTemplateKeySafe();
DROP PROCEDURE IF EXISTS UpgradeTemplateKeySafe;

-- +goose Down
DROP PROCEDURE IF EXISTS RollbackTemplateKeySafe;

-- +goose StatementBegin
CREATE PROCEDURE RollbackTemplateKeySafe()
BEGIN
    DECLARE CONTINUE HANDLER FOR 1091 BEGIN END; -- 索引或列不存在时忽略

    ALTER TABLE `template` DROP INDEX `uk_template_tenant_key`;
    ALTER TABLE `template` DROP COLUMN `key`;
END;
-- +goose StatementEnd

CALL RollbackTemplateKeySafe();
DROP PROCEDURE IF EXISTS RollbackTemplateKeySafe;
