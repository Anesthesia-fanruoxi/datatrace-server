"""数据源管理用例（DS）。"""
from runner import case
from ctx import Ctx


@case("DS-01", "P0", "创建数据源：连接可用，密码不以明文返回")
def ds_01(c: Ctx):
    ds = c.create_ds("ds01")
    c.check(ds.get("id"), "创建响应缺少 id", ds)
    c.check(ds.get("password") != c.s.mysql_password, "创建响应不应返回明文密码", ds)
    if ds.get("password") != "******":
        c.info(f"观察：创建响应 password 字段不是 ******（是密文）: {str(ds.get('password'))[:24]}…")
    got = c.api.get(f"/datasources/{ds['id']}")
    c.check(got.get("password") == "******", "详情接口应脱敏密码", got)
    listed = c.api.get("/datasources") or []
    row = next((x for x in listed if x.get("id") == ds["id"]), None)
    c.check(row is not None, "列表未返回新建数据源")
    c.check(row.get("password") == "******", "列表应脱敏密码", row)
    # 创建后立即可连接
    res = c.api.post(f"/datasources/{ds['id']}/test", {})
    c.check("连接成功" in str(res.get("message", "")), "数据源连接测试应成功", res)


@case("DS-02", "P0", "使用凭据创建数据源并测试连接")
def ds_02(c: Ctx):
    cred = c.create_credential("ds02", username="root", password="root")
    ds = c.create_ds("ds02", credential_id=cred["id"])
    c.check(ds.get("credential_id") == cred["id"], "数据源应绑定凭据", ds)
    c.check(ds.get("username") == "root", "数据源应使用凭据用户名", ds)
    res = c.api.post(f"/datasources/{ds['id']}/test", {})
    c.check("连接成功" in str(res.get("message", "")), "凭据型数据源连接应成功", res)


@case("DS-04", "P0", "数据源连接测试：可达成功、不可达失败")
def ds_04(c: Ctx):
    ds = c.create_ds("ds04")
    res = c.api.post(f"/datasources/{ds['id']}/test", {})
    c.check("连接成功" in str(res.get("message", "")), "可达数据源测试应成功", res)
    # 按 payload 测试：成功
    res2 = c.api.post("/datasources/test", {
        "host": c.s.mysql_host, "port": c.s.mysql_port,
        "username": c.s.mysql_user, "password": c.s.mysql_password,
    })
    c.check("连接成功" in str(res2.get("message", "")), "payload 方式可达测试应成功", res2)
    # 按 payload 测试：不可达
    status, body = c.api.post("/datasources/test", {
        "host": "127.0.0.1", "port": 1, "username": "root", "password": "root",
    }, allow_error=True)
    c.check(status == 400 or body.get("code") == 400, "不可达应返回失败", {"status": status, "body": body})
    c.check(body.get("message"), "失败应带原因", body)
    c.note("unreachable_error", body.get("message"))


@case("DS-05", "P1", "查询数据库/表/字段元数据")
def ds_05(c: Ctx):
    ds = c.create_ds("ds05")
    dbs = c.api.get(f"/datasources/{ds['id']}/databases") or []
    c.check(isinstance(dbs, list) and dbs, "数据库列表不应为空", dbs)
    test_db = next((d for d in dbs if d.get("database") == "test"), None)
    c.check(test_db is not None, "应能发现 test 库", [d.get("database") for d in dbs])
    tables = test_db.get("tables") or []
    c.check("test_users" in tables, "test 库应包含 test_users", tables)
    c.note("metadata_counts", {"databases": len(dbs), "test_tables": len(tables)})

    # 两种等价接口都应返回数据库+表结构
    structs = c.api.get(f"/datasources/{ds['id']}/database-tables") or []
    c.check(any(d.get("database") == "test" for d in structs), "database-tables 应包含 test 库")

    cols = c.api.get(f"/datasources/{ds['id']}/tables/test/test_users/columns") or []
    c.check(isinstance(cols, list) and cols, "字段列表不应为空", cols)
    names = [col.get("name") for col in cols]
    c.check("id" in names and "username" in names, "应返回字段名", names)
    c.check(any(col.get("type") for col in cols), "应返回字段类型", cols[:2])
    c.note("test_users_columns", names)


@case("DS-08", "P0", "被任务引用的数据源禁止删除")
def ds_08(c: Ctx):
    src_db = c.new_db("ds08_src")
    c.seed_table(src_db, "items", "id INT PRIMARY KEY, name VARCHAR(32)", [(1, "a")])
    src = c.create_ds("ds08-src", role="source")
    dst = c.create_ds("ds08-dst", role="target")
    c.create_task(
        "ds08",
        source_id=src["id"],
        targets=[{
            "target_id": dst["id"],
            "database_mappings": [{
                "source_db": src_db, "target_db": c.db_name("ds08_dst"),
                "tables": [{"source_table": "items", "target_table": "items", "selected": True}],
            }],
        }],
        mode="full",
    )
    for ds, label in ((src, "源"), (dst, "目标")):
        status, body = c.api.delete(f"/datasources/{ds['id']}", allow_error=True)
        c.check(status == 400 or body.get("code") == 400, f"被任务引用的{label}数据源应禁止删除", {"status": status, "body": body})
        msg = body.get("message") or ""
        c.check("任务" in msg, f"{label}数据源删除失败信息应说明被任务引用", body)
        c.note(f"delete_{label}", msg)


@case("DS-12", "P1", "非法数据源参数被校验拒绝")
def ds_12(c: Ctx):
    cases = [
        ("空 host", {"name": c.unique("ds12a"), "type": "mysql", "host": "", "port": 3306, "username": "root", "password": "root"}),
        ("端口 0", {"name": c.unique("ds12b"), "type": "mysql", "host": "192.168.6.2", "port": 0, "username": "root", "password": "root"}),
        ("端口超界", {"name": c.unique("ds12c"), "type": "mysql", "host": "192.168.6.2", "port": 70000, "username": "root", "password": "root"}),
        ("非法类型", {"name": c.unique("ds12d"), "type": "postgres", "host": "192.168.6.2", "port": 3306, "username": "root", "password": "root"}),
    ]
    for label, payload in cases:
        status, body = c.api.post("/datasources", payload, allow_error=True)
        c.check(status == 400 or body.get("code") == 400, f"{label} 应被拒绝", {"status": status, "body": body})
    c.note("invalid_cases", len(cases))
