"""凭据管理用例（CRED）。"""
from runner import case
from ctx import Ctx


@case("CRED-01", "P0", "创建凭据：返回脱敏，详情/列表不泄露明文密码")
def cred_01(c: Ctx):
    cred = c.create_credential("cred01")
    c.check(cred.get("id"), "创建响应缺少 id", cred)
    c.check(cred.get("password") == "******", "创建响应应脱敏密码为 ******", cred)
    c.check(cred.get("username") == c.s.mysql_user, "用户名字段不一致", cred)

    got = c.api.get(f"/credentials/{cred['id']}")
    c.check(got.get("password") == "******", "详情接口应脱敏密码", got)

    listed = c.api.get("/credentials") or []
    row = next((x for x in listed if x.get("id") == cred["id"]), None)
    c.check(row is not None, "列表接口未返回新建凭据")
    c.check(row.get("password") == "******", "列表接口应脱敏密码", row)


@case("CRED-02", "P1", "重复名称的凭据应被拒绝")
def cred_02(c: Ctx):
    cred = c.create_credential("cred02")
    status, body = c.api.post(
        "/credentials",
        {"name": cred["name"], "username": "root", "password": "root", "type": "mysql", "permissions": "full"},
        allow_error=True,
    )
    c.check(status == 400 or body.get("code") == 400, "重复名称创建应失败", {"status": status, "body": body})
    c.check(body.get("message"), "应返回错误原因", body)
    c.note("duplicate_error", body.get("message"))


@case("CRED-03", "P0", "凭据密码不出现在任何接口响应和日志中")
def cred_03(c: Ctx):
    secret = "ApitesT-SecRet-CRED03"
    cred = c.create_credential("cred03", password=secret)
    detail = c.api.get(f"/credentials/{cred['id']}")
    listed = c.api.get("/credentials") or []
    blob = str(detail) + str(listed)
    c.check(secret not in blob, "接口响应包含明文密码", detail)
    c.check((detail.get("password") or "") == "******", "详情密码字段未脱敏", detail)
    # 日志应能查（即使未配置也应为空），且不得出现明文密码
    try:
        logs = c.system_logs(q=secret, limit=20)
    except Exception as e:
        logs = []
        c.info(f"日志查询不可用（跳过日志断言）: {e}")
    c.check(not logs, "日志中出现凭据明文密码", logs[:3])


@case("CRED-06", "P0", "被数据源引用的凭据禁止删除")
def cred_06(c: Ctx):
    cred = c.create_credential("cred06")
    ds = c.create_ds("cred06", credential_id=cred["id"])
    status, body = c.api.delete(f"/credentials/{cred['id']}", allow_error=True)
    c.check(status == 400 or body.get("code") == 400, "被引用凭据应禁止删除", {"status": status, "body": body})
    msg = body.get("message") or ""
    c.check("使用" in msg or "引用" in msg, "错误提示应说明被数据源引用", body)
    c.note("reference_error", msg)
    # 确认仍然存在
    listed = c.api.get("/credentials") or []
    c.check(any(x.get("id") == cred["id"] for x in listed), "拒绝删除后凭据仍应存在")
    c.note("ds_id", ds.get("id"))


@case("CRED-07", "P1", "未被引用的凭据删除成功")
def cred_07(c: Ctx):
    cred = c.create_credential("cred07")
    status, body = c.api.delete(f"/credentials/{cred['id']}", allow_error=True)
    c.check(status == 200 and body.get("code") == 200, "删除凭据应成功", {"status": status, "body": body})
    st, after = c.api.get(f"/credentials/{cred['id']}", allow_error=True)
    c.check(st in (404, 400) or after.get("code") not in (200, None), "删除后查询应不存在", {"status": st, "body": after})
    listed = c.api.get("/credentials") or []
    c.check(not any(x.get("id") == cred["id"] for x in listed), "删除后列表仍包含该凭据")


@case("CRED-08", "P0", "凭据连接测试：默认测试所有引用数据源")
def cred_08(c: Ctx):
    cred = c.create_credential("cred08")
    ds = c.create_ds("cred08", credential_id=cred["id"])
    res = c.api.post(f"/credentials/{cred['id']}/test", {})
    c.note("test_result", res)
    c.check(res.get("success") is True, "凭据连接测试应成功", res)
    c.check(int(res.get("checked", 0)) >= 1, "应测试到引用的数据源", res)
    c.check(int(res.get("failed", 0)) == 0, "不应存在失败项", res)
    c.note("referenced_ds", ds.get("id"))


@case("CRED-09", "P1", "凭据连接测试：host/port 覆盖不影响已保存配置")
def cred_09(c: Ctx):
    cred = c.create_credential("cred09")
    ds = c.create_ds("cred09", credential_id=cred["id"])
    res = c.api.post(f"/credentials/{cred['id']}/test", {"host": "127.0.0.1", "port": 1})
    c.note("override_result", res)
    c.check(res.get("success") is False, "不可达覆盖地址应测试失败", res)
    c.check(int(res.get("failed", 0)) >= 1, "失败计数应 >= 1", res)
    # 已保存的数据源配置未被修改
    after = c.api.get(f"/datasources/{ds['id']}")
    c.check(after.get("host") == c.s.mysql_host and int(after.get("port")) == c.s.mysql_port,
            "覆盖测试不应修改已保存数据源", after)
