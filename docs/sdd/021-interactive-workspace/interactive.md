# WS-03 / WS-04

运行 `node --test tests/ui/{console,sql-editor,workspace-writes}.test.mjs`。首次全量 474 通过，追加原生元数据延迟断言后单独重跑以下三个场景均通过。

- SQL tabs isolate reversed completions — 两个库同名表逆序返回，取消只命中对应执行 ID，切库和重载恢复草稿，关页确认，退出清空。
- SQL workspace shows connection marks — 已加载表按需读取元数据，失焦后不弹出迟到结果，重复输入只发一次请求。
- PostgreSQL workspace loads tables independently — 两个同名表、脱敏字段和未知对象不推断列，不额外枚举目录。

Completion uses only authorized catalog entries in this tab. The flat SELECT scanner ignores comments, rejects nested SELECTs and resolves aliases after the caret. Native metadata promises are bounded to 32 entries and discarded on database change, catalog refresh or session cleanup. No execution SQL or backend access policy changed.
