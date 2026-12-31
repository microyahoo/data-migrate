package dmctl

import (
	"bytes"
	"fmt"
)

func renderPoolOutput(result any, columns ...string) []byte {
	object, _ := result.(map[string]any)
	if columns[0] == "pool_list" {
		items, _ := object["items"].([]any)
		rows := make([]any, 0, len(items))
		for _, item := range items {
			pool, _ := item.(map[string]any)
			view := snapshotCopy(pool)
			view["pool_id"] = pool["id"]
			members, _ := pool["members"].([]any)
			workers, _ := pool["worker_ids"].([]any)
			view["pool_member_count"], view["pool_worker_count"] = len(members), len(workers)
			if pool["built_in"] == true {
				view["pool_member_count"] = "未分配专属池的用户"
			}
			rows = append(rows, view)
		}
		var buffer bytes.Buffer
		if len(rows) == 0 {
			buffer.WriteString("本页暂无资源池\n")
		} else {
			buffer.Write(renderTable(rows, "pool_id", "code", "name", "built_in", "pool_member_count", "pool_worker_count"))
		}
		fmt.Fprintf(&buffer, "第 %s 页 · 每页 %s 条 · 共 %s 条\n", cell(object["page"]), cell(object["size"]), cell(object["total"]))
		return buffer.Bytes()
	}
	var buffer bytes.Buffer
	if columns[0] == "pool_action" {
		messages := map[string]string{"create": "资源池已创建", "update": "资源池名称已更新", "delete": "资源池已删除", "members": "资源池成员已替换", "workers": "资源池工作节点已替换"}
		fmt.Fprintf(&buffer, "✓ %s\n", messages[columns[1]])
		if columns[1] == "delete" {
			return buffer.Bytes()
		}
	}
	view := snapshotCopy(object)
	view["pool_id"] = view["id"]
	delete(view, "id")
	var rows []taskDisplayField
	workerSection(&rows, view, "基本信息", "pool_id code name built_in created_at updated_at")
	rows = append(rows, taskDisplayField{"成员", detailSectionValue{}})
	if object["built_in"] == true {
		rows = append(rows, taskDisplayField{"成员规则", "未分配专属资源池的用户自动使用默认资源池"})
	} else {
		rows = append(rows, taskDisplayField{"用户名", object["members"]})
	}
	rows = append(rows, taskDisplayField{"工作节点", detailSectionValue{}}, taskDisplayField{"工作节点 ID", object["worker_ids"]})
	renderTaskDetailFields(&buffer, rows, "")
	return buffer.Bytes()
}
