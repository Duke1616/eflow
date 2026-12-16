package rule

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/Duke1616/eflow/internal/domain"
	"github.com/ecodeclub/ekit/slice"
	"github.com/samber/lo"
	"github.com/xen0n/go-workwx"
)

type Field struct {
	IsShort bool   `json:"is_short"`
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

type FieldProcessor struct {
	rules      []Rule
	provide    uint8
	data       map[string]interface{}
	ruleMap    map[string]Rule
	optionsMap map[string]map[interface{}]string
}

func GetFields(rules []Rule, provide uint8, data map[string]interface{}) []Field {
	// 浅拷贝表单数据，防止内部删除隐藏字段或系统保留变量破坏调用方的原始数据结构
	clonedData := make(map[string]interface{}, len(data))
	for k, v := range data {
		clonedData[k] = v
	}

	fp := &FieldProcessor{
		rules:   rules,
		provide: provide,
		data:    clonedData,
	}

	fp.initialize()
	fp.filterHiddenFields()

	switch provide {
	case SystemProvide:
		return fp.processSystemFields()
	case WechatProvide:
		return fp.processWechatFields()
	default:
		return nil
	}
}

func (fp *FieldProcessor) initialize() {
	fp.ruleMap = slice.ToMap(fp.rules, func(element Rule) string {
		return element.Field
	})

	fp.optionsMap = make(map[string]map[interface{}]string)
	for _, r := range fp.rules {
		if len(r.Options) > 0 {
			fp.optionsMap[r.Field] = slice.ToMapV(r.Options, func(opt Options) (interface{}, string) {
				return opt.Value, opt.Label
			})
		}
	}
}

func (fp *FieldProcessor) filterHiddenFields() {
	for _, rule := range fp.rules {
		if rule.NotifyHidden {
			delete(fp.data, rule.Field)
			continue
		}

		if _, ok := rule.Style["notify_display"]; ok {
			delete(fp.data, rule.Field)
		}
	}

	// 过滤系统保留流程变量：此类变量属于流程运行时元数据（如发起人、工单ID、模板名），
	// 卡片标题已公示提单人与模板名称，正文字段严禁泄漏此类英文原始 Key
	for key := range fp.data {
		if domain.IsSystemVariable(key) {
			delete(fp.data, key)
		}
	}
}

func (fp *FieldProcessor) processSystemFields() []Field {
	var fields []Field
	keys := fp.getSortedKeys()

	for _, field := range keys {
		value := fp.data[field]
		title := fp.getFieldTitle(field)
		displayValue := fp.getDisplayValue(field, value)

		fields = append(fields, Field{
			IsShort: true,
			Tag:     "lark_md",
			Content: fmt.Sprintf(`**%s:**\n%v`, title, displayValue),
		})
	}

	return AddRowSpacers(fields)
}

func (fp *FieldProcessor) processWechatFields() []Field {
	oaData, err := wechatUnmarshal(fp.data)
	if err != nil {
		return nil
	}

	var fields []Field

	for _, contents := range oaData.ApplyData.Contents {
		key := contents.ID
		if len(contents.Title) > 0 {
			key = contents.Title[0].Text
		}
		content := fp.processWechatContent(contents)

		if content != "" {
			fields = append(fields, Field{
				IsShort: true,
				Tag:     "lark_md",
				Content: fmt.Sprintf(`**%s:**\n%v`, key, content),
			})
		}
	}

	return fields
}

func wechatUnmarshal(data map[string]interface{}) (workwx.OAApprovalDetail, error) {
	evtData, err := json.Marshal(data)
	if err != nil {
		return workwx.OAApprovalDetail{}, err
	}

	var oaDetail workwx.OAApprovalDetail
	err = json.Unmarshal(evtData, &oaDetail)
	return oaDetail, err
}

func (fp *FieldProcessor) processWechatContent(contents workwx.OAContent) string {
	switch contents.Control {
	case "Selector":
		switch contents.Value.Selector.Type {
		case "single":
			// 防御：单选未选择或选项切片为空时避免 Panic
			if len(contents.Value.Selector.Options) == 0 || len(contents.Value.Selector.Options[0].Value) == 0 {
				return ""
			}
			return contents.Value.Selector.Options[0].Value[0].Text
		case "multi":
			// 防御：多选过滤空值选项
			values := lo.FilterMap(contents.Value.Selector.Options, func(opt workwx.OAContentSelectorOption, _ int) (string, bool) {
				if len(opt.Value) == 0 {
					return "", false
				}
				return opt.Value[0].Text, true
			})
			return strings.Join(values, ", ")
		}
	case "Textarea":
		return contents.Value.Text
	default:
		return ""
	}
	return ""
}

func (fp *FieldProcessor) getSortedKeys() []string {
	keys := make([]string, 0, len(fp.data))
	for key := range fp.data {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (fp *FieldProcessor) getFieldTitle(field string) string {
	if rule, ok := fp.ruleMap[field]; ok {
		return rule.Title
	}
	return field
}

func (fp *FieldProcessor) getDisplayValue(field string, value interface{}) string {
	if value == nil {
		return ""
	}

	if reflect.TypeOf(value).Kind() == reflect.Slice {
		return fp.processSliceValue(field, value)
	}
	return fp.processSingleValue(field, value)
}

func (fp *FieldProcessor) processSliceValue(field string, value interface{}) string {
	sli := reflect.ValueOf(value)
	results := make([]string, 0, sli.Len())

	for i := 0; i < sli.Len(); i++ {
		item := sli.Index(i).Interface()
		if label := fp.getOptionLabel(field, item); label != "" {
			results = append(results, label)
		} else if item != nil {
			results = append(results, fmt.Sprintf("%v", item))
		}
	}

	return strings.Join(results, ", ")
}

func (fp *FieldProcessor) processSingleValue(field string, value interface{}) string {
	if label := fp.getOptionLabel(field, value); label != "" {
		return label
	}

	display := fmt.Sprint(value)
	rule := fp.ruleMap[field]
	precision, err := convertToNumber(rule.Props["precision"])
	if rule.Type == "inputNumber" && err == nil && precision == 0 {
		// 流程变量会把表单数值转成定点字符串，卡片显示完整整数即可。
		integer, fraction, hasFraction := strings.Cut(display, ".")
		if hasFraction && fraction != "" && strings.Trim(fraction, "0") == "" {
			if _, err := strconv.ParseInt(integer, 10, 64); err == nil {
				return integer
			}
		}
	}
	return display
}

func (fp *FieldProcessor) getOptionLabel(field string, value interface{}) string {
	options, ok := fp.optionsMap[field]
	if !ok {
		return ""
	}

	// 1. 直接通过原始值匹配（针对 interface{} 的 key）
	if label, exists := options[value]; exists {
		return label
	}

	// 2. 尝试数字转换匹配
	if num, err := convertToNumber(value); err == nil {
		if label, exists := options[num]; exists {
			return label
		}
	}

	// 3. 最后退避到字符串匹配
	valueStr := fmt.Sprintf("%v", value)
	if label, exists := options[valueStr]; exists {
		return label
	}

	return ""
}

func convertToNumber(value interface{}) (float64, error) {
	switch v := value.(type) {
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return reflect.ValueOf(v).Convert(reflect.TypeOf(float64(0))).Float(), nil
	default:
		return 0, fmt.Errorf("not a number")
	}
}

// AddRowSpacers 专门为 rule.Field 提供的排列空行补位函数
// 确保每个飞书短字段在达到双列满排后，插入占位使其下一项换行
func AddRowSpacers(fields []Field) []Field {
	var results []Field
	for i, f := range fields {
		results = append(results, f)
		if (i+1)%2 == 0 {
			results = append(results, Field{
				IsShort: false,
				Tag:     "lark_md",
				Content: "",
			})
		}
	}
	return results
}
