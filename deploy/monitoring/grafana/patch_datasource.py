#!/usr/bin/env python3
import argparse
import copy
import json
from pathlib import Path

from generate import combined_variables


def patch_dashboard(source):
    dashboard = copy.deepcopy(source.get("dashboard", source))
    replacements = {item["name"]: item for item in combined_variables() if item["name"] in ("datasource", "cluster")}
    existing = dashboard["templating"]["list"]
    dashboard["templating"]["list"] = list(replacements.values()) + [item for item in existing if item["name"] not in replacements]

    def update_links(value):
        if isinstance(value, dict):
            for key, child in value.items():
                if key == "url" and isinstance(child, str):
                    value[key] = child.replace('&${cluster:queryparam}', '')
                else:
                    update_links(child)
        elif isinstance(value, list):
            for child in value:
                update_links(child)

    update_links(dashboard)
    dashboard["id"] = None
    return dashboard


def main():
    parser = argparse.ArgumentParser(description="仅修复已导入面板的数据源变量，保留线上布局及查询；不执行远端写入")
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    arguments = parser.parse_args()
    dashboard = patch_dashboard(json.loads(arguments.source.read_text()))
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    arguments.output.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2) + "\n")
    print(arguments.output)


if __name__ == "__main__":
    main()
