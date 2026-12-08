package domain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestValidateTemplateKey(t *testing.T) {
	// 正则量词 {1,63} 是配合首字母凑成总长 2-64，用字面长度断言把该口径锁死，防止量词被误改后静默漂移
	maxKey := "a" + strings.Repeat("b", 63)
	assert.Len(t, maxKey, 64)

	testCases := []struct {
		name    string
		key     string
		wantErr string
	}{
		{name: "空串表示未启用寻址键直接放行", key: ""},
		{name: "小写字母开头的业务语义键合法", key: "ecs-apply"},
		{name: "下划线与数字混排合法", key: "db_apply_v2"},
		{name: "恰好两位达到长度下限", key: "ab"},
		{name: "恰好六十四位达到长度上限", key: maxKey},
		{name: "单字符不满足最小长度", key: "a", wantErr: "非法"},
		{name: "超出六十四位上限被拒绝", key: maxKey + "c", wantErr: "非法"},
		{name: "大写会撞 MySQL 大小写不敏感排序规则故拒绝", key: "ECS-Apply", wantErr: "非法"},
		{name: "数字开头会与自增 ID 混淆故拒绝", key: "123-ecs", wantErr: "非法"},
		{name: "短横线开头非法", key: "-ecs", wantErr: "非法"},
		{name: "含空格非法", key: "ecs apply", wantErr: "非法"},
		{name: "含中文非法", key: "ecs-申请", wantErr: "非法"},
		{name: "含点号非法", key: "ecs.apply", wantErr: "非法"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateTemplateKey(tc.key)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}
}
