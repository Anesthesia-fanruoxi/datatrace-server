"""最小 HTTP 客户端：统一解析 DataTrace 的 {code,message,data} 响应。"""
import json
import urllib.error
import urllib.parse
import urllib.request


class ApiError(Exception):
    def __init__(self, method, path, http_status, code, message, body=None):
        self.method = method
        self.path = path
        self.http_status = http_status
        self.code = code
        self.message = message
        self.body = body
        super().__init__(f"{method} {path} -> HTTP {http_status} code {code}: {message}")


class Api:
    def __init__(self, base: str, timeout: float = 20.0):
        self.base = base.rstrip("/")
        self.timeout = timeout

    def _url(self, path: str, params=None) -> str:
        url = self.base + path
        if params:
            clean = {k: v for k, v in params.items() if v is not None}
            if clean:
                url += "?" + urllib.parse.urlencode(clean)
        return url

    def call(self, method: str, path: str, body=None, params=None, allow_error: bool = False):
        url = self._url(path, params)
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
        elif method in ("POST", "PUT"):
            data = b"{}"
        req = urllib.request.Request(
            url,
            data=data,
            method=method,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                status = resp.status
                raw = resp.read()
        except urllib.error.HTTPError as e:
            status = e.code
            raw = e.read()
        except Exception as e:  # 网络层失败
            raise ApiError(method, path, 0, 0, f"请求失败: {e}")

        try:
            parsed = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            parsed = {"code": -1, "message": raw.decode("utf-8", "replace")[:300]}

        code = parsed.get("code")
        if status >= 400 or code not in (200, None):
            if allow_error:
                return status, parsed
            raise ApiError(method, path, status, code, parsed.get("message", ""), parsed)
        if allow_error:
            return status, parsed
        return parsed.get("data")

    def get(self, path, params=None, allow_error=False):
        return self.call("GET", path, params=params, allow_error=allow_error)

    def post(self, path, body=None, allow_error=False):
        return self.call("POST", path, body=body, allow_error=allow_error)

    def put(self, path, body=None, allow_error=False):
        return self.call("PUT", path, body=body, allow_error=allow_error)

    def delete(self, path, allow_error=False):
        return self.call("DELETE", path, allow_error=allow_error)
