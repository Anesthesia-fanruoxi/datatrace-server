"""测试配置：全部可用环境变量覆盖，默认值指向当前调试环境。"""
import os
from dataclasses import dataclass


@dataclass
class Settings:
    api_base: str
    mysql_host: str
    mysql_port: int
    mysql_user: str
    mysql_password: str
    poll_interval: float
    timeout: float
    full_timeout: float

    @property
    def mysql_desc(self) -> str:
        return f"{self.mysql_host}:{self.mysql_port}"


def load_settings() -> Settings:
    return Settings(
        api_base=os.environ.get("DT_API_BASE", "http://192.168.7.2:3000/api/v1").rstrip("/"),
        mysql_host=os.environ.get("DT_MYSQL_HOST", "192.168.6.2"),
        mysql_port=int(os.environ.get("DT_MYSQL_PORT", "3306")),
        mysql_user=os.environ.get("DT_MYSQL_USER", "root"),
        mysql_password=os.environ.get("DT_MYSQL_PASSWORD", "root"),
        poll_interval=float(os.environ.get("DT_POLL_INTERVAL", "1.0")),
        timeout=float(os.environ.get("DT_TIMEOUT", "90")),
        full_timeout=float(os.environ.get("DT_FULL_TIMEOUT", "300")),
    )
